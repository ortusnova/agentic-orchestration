"""Signed decision records (spec store plan-decisions-in-git, design D1 to D3),
against real git repositories and SSH signatures. The keys are ed25519,
which needs no hardware; the tests allow that type in place of the sk-*
types planlib requires."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from planlib.decisions import DECISIONS_DIR, KEYS_FILE, read_decisions
from planlib.schemas import Schemas
from planlib.state import Facts, story_states
from planlib.store import load_store
from tests.conftest import breakdown, deliverable

# The signed-store schemas: decision, keys and the version 3 plan graph, as
# the workbench's store template ships them.
SIGNED_SCHEMAS = ("decision", "keys", "plan-graph")
TEMPLATE_SCHEMAS = Path(__file__).resolve().parents[2] / "src/workbench/store_template/openspec/schemas/planning"

pytestmark = pytest.mark.skipif(shutil.which("ssh-keygen") is None, reason="ssh-keygen is not installed")

TEST_TYPES = ("ssh-ed25519",)


class Repo:
    """A spec store in a git repository, with people who sign commits."""

    def __init__(self, builder, tmp: Path):
        self.b = builder
        self.root = builder.root
        self.tmp = tmp
        self.keys: dict[str, Path] = {}
        for name in SIGNED_SCHEMAS:
            shutil.copy(TEMPLATE_SCHEMAS / f"{name}.schema.json", self.root / "openspec" / "schemas" / "planning")
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "t")
        self.git("config", "user.email", "t@example.com")
        builder.plan([("billing", [])])
        builder.change("billing", breakdown(deliverable("a"), deliverable("b"), deliverable("c", supersedes="a")))
        self.commit("plan")

    def git(self, *args: str) -> str:
        return subprocess.run(["git", "-C", str(self.root), *args], check=True, capture_output=True, text=True).stdout

    def key(self, name: str) -> Path:
        if name not in self.keys:
            path = self.tmp / f"key-{name}"
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", name, "-f", str(path)], check=True)
            self.keys[name] = path
        return self.keys[name]

    def pub(self, name: str) -> str:
        return Path(f"{self.key(name)}.pub").read_text().strip()

    def fp(self, name: str) -> str:
        out = subprocess.run(["ssh-keygen", "-l", "-E", "sha256", "-f", str(self.key(name)) + ".pub"],
                             check=True, capture_output=True, text=True).stdout
        return out.split()[1]

    def commit(self, message: str, signer: str | None = None) -> str:
        self.git("add", "-A")
        args = ["commit", "-q", "--allow-empty", "-m", message]
        if signer:
            args = ["-c", "gpg.format=ssh", "-c", f"user.signingkey={self.key(signer)}", *args, "-S"]
        self.git(*args)
        return self.git("rev-parse", "HEAD").strip()

    def write_keys(self, people: dict) -> None:
        path = self.root / KEYS_FILE
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump({"schema_version": 1, "people": people}, sort_keys=False))

    def record(self, name: str, decision: str, story: str, by: str, previous: str = "none",
               digest: str | None = None, reason: str | None = None) -> str:
        path = f"{DECISIONS_DIR}/{name}.yaml"
        doc = {"schema_version": 1, "decision": decision, "story": story,
               "digest": digest or self.digest(story), "previous": previous, "by": by, "at": "2026-11-28T00:00:00Z"}
        if reason:
            doc["reason"] = reason
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(yaml.safe_dump(doc, sort_keys=False))
        return path

    def digest(self, story: str) -> str:
        from planlib.approval import resolved, story_digest
        store = load_store(self.root, Schemas.load(self.root))
        change, _, did = story.partition("/")
        bd = store.breakdowns[change]
        d = next(d for d in bd.doc["deliverables"] if d["id"] == did)
        return story_digest(resolved(bd.doc, d))

    def read(self, root_key: str | None = "alice", facts: Facts = Facts()):
        schemas = Schemas.load(self.root)
        store = load_store(self.root, schemas)
        stories = {f"{c}/{d['id']}" for c, bd in store.breakdowns.items() for d in bd.doc["deliverables"]}
        log = read_decisions(self.root, schemas, root_key=self.fp(root_key) if root_key else None,
                             stories=stories, key_types=TEST_TYPES)
        return log, story_states(store, log, facts)

    def root_keys(self) -> None:
        """The first keys.yaml: alice holds two admin keys and approves."""
        self.write_keys({"alice": {"roles": ["admin", "approver"],
                                   "keys": [{"key": self.pub("alice")}, {"key": self.pub("alice-spare")}]}})
        self.commit("keys", signer="alice")


@pytest.fixture
def repo(store, tmp_path) -> Repo:
    return Repo(store, tmp_path)


def why(log, path):
    return next(r.why for r in log.records if r.path == path)


def test_a_signed_approval_counts(repo):
    repo.root_keys()
    repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    log, states = repo.read()
    assert log.errors == [] and states["billing/b"].state == "approved"
    assert states["billing/a"].state == "draft"


def test_an_unsigned_or_unregistered_approval_does_not_count(repo):
    repo.root_keys()
    p1 = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve unsigned")
    p2 = repo.record("r2", "approve", "billing/a", "alice")
    repo.commit("approve by an agent", signer="agent")
    log, states = repo.read()
    assert states["billing/b"].state == "draft" and states["billing/a"].state == "draft"
    assert "not signed" in why(log, p1) and "not signed" in why(log, p2)


def test_the_signer_must_be_the_person_named(repo):
    repo.write_keys({"alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}, {"key": repo.pub("alice-spare")}]},
                     "bob": {"roles": ["approver"], "keys": [{"key": repo.pub("bob")}]}})
    repo.commit("keys", signer="alice")
    p = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("bob signs alice's name", signer="bob")
    log, states = repo.read()
    assert states["billing/b"].state == "draft" and "bob signed it" in why(log, p)


def test_without_a_root_key_nothing_counts(repo):
    repo.root_keys()
    repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    log, states = repo.read(root_key=None)
    assert states["billing/b"].state == "draft" and not log.checked and log.errors == []


def test_a_root_signed_by_another_key_does_not_count(repo):
    repo.root_keys()
    repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    log, states = repo.read(root_key="mallory")
    assert [e.code for e in log.errors] == ["keys_untrusted"] and states["billing/b"].state == "draft"


def test_one_admin_key_counts_with_a_warning(repo):
    repo.write_keys({"alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}]}})
    repo.commit("keys", signer="alice")
    repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    log, states = repo.read()
    assert log.errors == [] and states["billing/b"].state == "approved"
    assert len(log.warnings) == 1 and "second one" in log.warnings[0]


def test_two_admin_keys_need_no_warning(repo):
    repo.root_keys()
    log, _ = repo.read()
    assert log.warnings == []


def test_a_key_type_without_presence_is_refused(repo):
    repo.root_keys()
    schemas = Schemas.load(repo.root)
    log = read_decisions(repo.root, schemas, root_key=repo.fp("alice"), stories=set())
    assert [e.code for e in log.errors] == ["keys_untrusted"] and "person present" in log.errors[0].message


def test_an_approver_cannot_add_a_key(repo):
    repo.write_keys({"alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}, {"key": repo.pub("alice-spare")}]},
                     "bob": {"roles": ["approver"], "keys": [{"key": repo.pub("bob")}]}})
    repo.commit("keys", signer="alice")
    repo.write_keys({"alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}, {"key": repo.pub("alice-spare")}]},
                     "bob": {"roles": ["approver"], "keys": [{"key": repo.pub("bob")}]},
                     "carol": {"roles": ["approver"], "keys": [{"key": repo.pub("carol")}]}})
    repo.commit("bob adds carol", signer="bob")
    log, _ = repo.read()
    assert [e.code for e in log.errors] == ["keys_untrusted"]


def test_a_retired_key_counts_for_nothing_after(repo):
    repo.root_keys()
    repo.write_keys({"alice": {"roles": ["admin", "approver"],
                               "keys": [{"key": repo.pub("alice"), "retired": "2026-11-28 lost"},
                                        {"key": repo.pub("alice-spare")}]}})
    repo.commit("retire", signer="alice-spare")
    p = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve with the lost key", signer="alice")
    log, states = repo.read()
    assert log.errors == [] and states["billing/b"].state == "draft" and "not signed" in why(log, p)


def test_withdraw_needs_revision_and_the_same_text_is_refused(repo):
    repo.root_keys()
    a = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    w = repo.record("r2", "withdraw", "billing/b", "alice", previous=a, reason="the deploy moved")
    repo.commit("withdraw", signer="alice")
    log, states = repo.read()
    assert states["billing/b"].state == "needs_revision" and states["billing/b"].reason == "the deploy moved"
    assert not states["billing/b"].approvable
    again = repo.record("r3", "approve", "billing/b", "alice", previous=w)
    repo.commit("approve the same text", signer="alice")
    log, states = repo.read()
    assert states["billing/b"].state == "needs_revision" and "withdrawn" in why(log, again)


def test_a_stale_record_does_not_count(repo):
    repo.root_keys()
    a = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    stale = repo.record("r2", "withdraw", "billing/b", "alice", previous="none", reason="late")
    repo.commit("withdraw from an old tip", signer="alice")
    log, states = repo.read()
    assert states["billing/b"].state == "approved" and "stale" in why(log, stale)


def test_a_cancel_is_final(repo):
    repo.root_keys()
    c = repo.record("r1", "cancel", "billing/b", "alice", reason="not needed")
    repo.commit("cancel", signer="alice")
    late = repo.record("r2", "approve", "billing/b", "alice", previous=c)
    repo.commit("approve after cancel", signer="alice")
    log, states = repo.read()
    assert states["billing/b"].state == "cancelled" and "final" in why(log, late)


def test_a_changed_or_deleted_record_makes_the_plan_invalid(repo):
    repo.root_keys()
    a = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    (repo.root / a).unlink()
    repo.commit("delete it")
    log, _ = repo.read()
    assert [e.code for e in log.errors] == ["decision_changed"]


def test_a_replacement_approval_retires_the_old_story(repo):
    repo.root_keys()
    repo.record("r1", "approve", "billing/c", "alice")
    repo.commit("approve the replacement", signer="alice")
    _, states = repo.read()
    assert states["billing/a"].state == "retired" and states["billing/a"].lineage == ["billing/a", "billing/c"]


def test_an_edit_to_an_approved_story_reads_draft(repo):
    repo.root_keys()
    repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    repo.b.change("billing", breakdown(deliverable("a"), deliverable("b", title="Renamed"),
                                       deliverable("c", supersedes="a")))
    repo.commit("edit")
    _, states = repo.read()
    assert states["billing/b"].state == "draft" and "earlier text" in states["billing/b"].reason


def test_a_started_story_edited_after_its_approval_cannot_be_approved_again(repo):
    repo.root_keys()
    a = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    repo.b.change("billing", breakdown(deliverable("a"), deliverable("b", title="Renamed"),
                                       deliverable("c", supersedes="a")))
    repo.commit("edit")
    repo.record("r2", "approve", "billing/b", "alice", previous=a)
    repo.commit("approve the new text", signer="alice")
    _, states = repo.read(facts=Facts(started=frozenset({"billing/b"})))
    assert states["billing/b"].state == "draft" and not states["billing/b"].approvable


def test_records_merged_from_a_branch_count_in_arrival_order(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "side")
    a = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve on a branch", signer="alice")
    repo.git("checkout", "-q", "main")
    repo.git("merge", "-q", "--no-ff", "-m", "merge", "side")
    log, states = repo.read()
    assert states["billing/b"].state == "approved", why(log, a)


def test_a_record_added_by_a_merge_commit_does_not_count(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "side")
    repo.commit("empty", signer="alice")
    repo.git("checkout", "-q", "main")
    repo.git("merge", "-q", "--no-ff", "--no-commit", "side")
    p = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("merge that adds a record", signer="alice")
    log, states = repo.read()
    assert states["billing/b"].state == "draft" and "merge" in why(log, p)


def test_two_records_about_one_story_in_one_commit_do_not_count(repo):
    repo.root_keys()
    p1 = repo.record("r1", "approve", "billing/b", "alice")
    repo.record("r2", "withdraw", "billing/b", "alice", reason="x")
    repo.commit("two", signer="alice")
    log, states = repo.read()
    assert states["billing/b"].state == "draft" and "another record" in why(log, p1)


def test_a_key_added_and_used_in_one_merge_does_not_count(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "side")
    repo.write_keys({"alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}, {"key": repo.pub("alice-spare")}]},
                     "bob": {"roles": ["approver"], "keys": [{"key": repo.pub("bob")}]}})
    repo.commit("add bob", signer="alice")
    p = repo.record("r1", "approve", "billing/b", "bob")
    repo.commit("bob approves", signer="bob")
    repo.git("checkout", "-q", "main")
    repo.git("merge", "-q", "--no-ff", "-m", "merge", "side")
    log, states = repo.read()
    assert log.errors == [] and states["billing/b"].state == "draft" and "not signed" in why(log, p)
    assert "bob" in log.keys.people


def test_a_merge_commit_that_changes_keys_does_not_count(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "side")
    repo.commit("empty", signer="alice")
    repo.git("checkout", "-q", "main")
    repo.git("merge", "-q", "--no-ff", "--no-commit", "side")
    repo.write_keys({"alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}, {"key": repo.pub("alice-spare")}]},
                     "mallory": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("mallory")}]}})
    repo.commit("merge that adds mallory", signer="alice")
    log, _ = repo.read()
    assert [e.code for e in log.errors] == ["keys_untrusted"] and "merge commit" in log.errors[0].message


def test_a_version_3_graph_carries_each_story_state(repo):
    from planlib import validate
    repo.root_keys()
    repo.record("r1", "approve", "billing/c", "alice")
    repo.commit("approve", signer="alice")
    r = validate(repo.root, show=lambda *_: {}, root_key=repo.fp("alice"), key_types=TEST_TYPES)
    assert r.errors == [] and r.graph["schema_version"] == 3
    nodes = {n["plan_key"]: n for n in r.graph["nodes"]}
    assert nodes["billing/c"]["state"] == "approved" and nodes["billing/c"]["approval"] == "approved"
    assert nodes["billing/a"]["state"] == "retired" and nodes["billing/a"]["state_reason"] == "replaced by billing/c"
    assert nodes["billing/c"]["decisions"][0]["by"] == "alice"


def test_a_deleted_record_leaves_no_graph(repo):
    from planlib import validate
    repo.root_keys()
    a = repo.record("r1", "approve", "billing/b", "alice")
    repo.commit("approve", signer="alice")
    (repo.root / a).unlink()
    repo.commit("delete")
    r = validate(repo.root, show=lambda *_: {}, root_key=repo.fp("alice"), key_types=TEST_TYPES)
    assert r.graph is None and [e.code for e in r.errors] == ["decision_changed"]


@pytest.mark.skipif(shutil.which("openspec") is None, reason="openspec not installed")
def test_decide_writes_and_signs_one_commit(repo, tmp_path):
    from planlib import validate
    from planlib.decide import DecideError, check_at_tip, decide
    repo.root_keys()
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(repo.root), str(remote)], check=True)
    repo.git("remote", "add", "origin", str(remote))
    repo.git("fetch", "-q", "origin")
    repo.git("remote", "set-head", "origin", "main")
    repo.git("config", "gpg.format", "ssh")
    repo.git("config", "user.signingkey", str(repo.key("alice")))
    check_at_tip(repo.root)
    r = validate(repo.root, show=lambda *_: {}, root_key=repo.fp("alice"), key_types=TEST_TYPES)
    with pytest.raises(DecideError, match="covers no requirement"):
        decide(r, "approve", ["billing/b"], by="alice", reason=None)
    repo.b.specs_for_covers = True
    repo.b.change("billing", breakdown(deliverable("a"), deliverable("b", covers=["billing/x#Thing"]),
                                       deliverable("c", supersedes="a")))
    (repo.root / "openspec/changes/billing/proposal.md").write_text("## Why\n\nbilling\n\n## What Changes\n\n- x\n")
    repo.commit("spec")
    r = validate(repo.root, root_key=repo.fp("alice"), key_types=TEST_TYPES)
    # The person is told that the key may wait for a touch, once, before
    # the commit exists: git's own output is captured.
    notes = []
    head = repo.git("rev-parse", "HEAD")
    done = decide(r, "approve", ["billing/b"], by="alice", reason=None,
                  notify=lambda note: notes.append((note, repo.git("rev-parse", "HEAD"))))
    assert len(notes) == 1 and "touch your security key" in notes[0][0] and notes[0][1] == head, notes
    assert len(done.paths) == 1 and done.paths[0].endswith("-approve-billing--b.yaml")
    log, states = repo.read()
    assert states["billing/b"].state == "approved", [x.why for x in log.records]
    with pytest.raises(DecideError, match="not at the tip"):
        check_at_tip(repo.root)


def test_the_graph_of_a_signed_store_needs_the_forge(repo, capsys):
    from planlib.cli import main
    repo.root_keys()
    assert main(["graph", "--store", str(repo.root)]) == 2
    assert "--repository" in capsys.readouterr().err


def _signed_merge(repo: Repo, branch: str, *, signer: str | None = "alice", message: str | None = None) -> str:
    msg = message or f"Merge branch '{branch}'"
    args = ["merge", "-q", "--no-ff", "-m", msg]
    if signer:
        args = ["-c", "gpg.format=ssh", "-c", f"user.signingkey={repo.key(signer)}", *args, "-S"]
    repo.git(*args, branch)
    return repo.git("rev-parse", "HEAD").strip()


def test_signed_merge_approves_new_covered_stories_in_one_step(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "feat/new-epic")
    repo.b.plan([("billing", []), ("search", [])])
    repo.b.change("search", breakdown(
        deliverable("idx", covers=["search/x#Index"]),
        deliverable("query", covers=["search/x#Query"], depends_on=["idx"]),
        deliverable("no-spec", covers=[]),
        deliverable("done-elsewhere", covers=["search/x#Done"], delivered_by=["org/repo#1"]),
    ))
    repo.commit("add search epic")
    repo.git("checkout", "-q", "main")
    merge_sha = _signed_merge(repo, "feat/new-epic", signer="alice")

    log, states = repo.read()
    assert log.errors == []
    assert states["search/idx"].state == "approved"
    assert states["search/query"].state == "approved"
    assert states["search/idx"].previous == f"commit:{merge_sha}"
    assert states["search/idx"].decisions[0]["by"] == "alice"
    assert states["search/idx"].decisions[0]["commit"] == merge_sha
    # Uncovered story stays draft; delivered_by stays delivered; untouched billing stories stay draft.
    assert states["search/no-spec"].state == "draft"
    assert states["search/done-elsewhere"].state == "delivered"
    assert states["billing/a"].state == "draft"
    assert states["billing/b"].state == "draft"


def test_unsigned_or_non_approver_merge_leaves_stories_draft(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "feat/unsigned")
    repo.b.plan([("billing", []), ("search", [])])
    repo.b.change("search", breakdown(deliverable("idx", covers=["search/x#Index"])))
    repo.commit("add search")
    repo.git("checkout", "-q", "main")
    _signed_merge(repo, "feat/unsigned", signer=None)

    repo.git("checkout", "-q", "-b", "feat/agent-signed")
    repo.b.plan([("billing", []), ("search", []), ("auth", [])])
    repo.b.change("auth", breakdown(deliverable("sso", covers=["auth/x#SSO"])))
    repo.commit("add auth")
    repo.git("checkout", "-q", "main")
    _signed_merge(repo, "feat/agent-signed", signer="agent")

    log, states = repo.read()
    assert log.errors == []
    assert states["search/idx"].state == "draft"
    assert states["auth/sso"].state == "draft"


def test_signed_merge_with_opt_out_trailer_leaves_stories_draft(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "feat/draft-only")
    repo.b.plan([("billing", []), ("search", [])])
    repo.b.change("search", breakdown(deliverable("idx", covers=["search/x#Index"])))
    repo.commit("add draft search")
    repo.git("checkout", "-q", "main")
    _signed_merge(repo, "feat/draft-only", signer="alice",
                  message="Merge feat/draft-only\n\nPlanlib-Approve: none")

    log, states = repo.read()
    assert log.errors == []
    assert states["search/idx"].state == "draft"


def test_signed_merge_approves_only_modified_stories_and_chains_withdraw_cancel(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "feat/revise-b")
    repo.b.change("billing", breakdown(
        deliverable("a", covers=["billing/x#A"]),
        deliverable("b", title="Revised B", covers=["billing/x#B"]),
        deliverable("c", supersedes="a"),
    ))
    repo.commit("revise a and b")
    repo.git("checkout", "-q", "main")
    merge_sha = _signed_merge(repo, "feat/revise-b", signer="alice")

    log, states = repo.read()
    assert log.errors == []
    assert states["billing/a"].state == "approved"
    assert states["billing/b"].state == "approved"
    assert states["billing/c"].state == "draft"

    # Withdraw billing/b chaining previous: commit:<merge_sha>.
    w = repo.record("r1-withdraw", "withdraw", "billing/b", "alice",
                    previous=f"commit:{merge_sha}", reason="needs split")
    repo.commit("withdraw b", signer="alice")
    log, states = repo.read()
    assert log.errors == []
    assert states["billing/b"].state == "needs_revision"
    assert states["billing/b"].reason == "needs split"

    # A signed merge revising billing/b re-approves it cleanly.
    repo.git("checkout", "-q", "-b", "feat/fix-b")
    repo.b.change("billing", breakdown(
        deliverable("a", covers=["billing/x#A"]),
        deliverable("b", title="Split B v2", covers=["billing/x#B"]),
        deliverable("c", supersedes="a"),
    ))
    repo.commit("split b v2")
    repo.git("checkout", "-q", "main")
    _signed_merge(repo, "feat/fix-b", signer="alice")
    log, states = repo.read()
    assert log.errors == []
    assert states["billing/b"].state == "approved"
    assert states["billing/b"].decisions[-1]["by"] == "alice"
    assert w in [d["path"] for d in states["billing/b"].decisions]


def test_signed_merge_cannot_resurrect_cancelled_or_edit_started_story(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "feat/init-ab")
    repo.b.change("billing", breakdown(
        deliverable("a", covers=["billing/x#A"]),
        deliverable("b", covers=["billing/x#B"]),
        deliverable("c", supersedes="a"),
    ))
    repo.commit("cover a and b")
    repo.git("checkout", "-q", "main")
    merge1 = _signed_merge(repo, "feat/init-ab", signer="alice")

    # Cancel billing/a.
    repo.record("r1-cancel", "cancel", "billing/a", "alice",
                previous=f"commit:{merge1}", reason="obsolete")
    repo.commit("cancel a", signer="alice")

    # Try revising both cancelled a and started b in a signed merge.
    repo.git("checkout", "-q", "-b", "feat/edit-both")
    repo.b.change("billing", breakdown(
        deliverable("a", title="Try resurrect A", covers=["billing/x#A"]),
        deliverable("b", title="Edited after start", covers=["billing/x#B"]),
        deliverable("c", supersedes="a"),
    ))
    repo.commit("edit a and b")
    repo.git("checkout", "-q", "main")
    _signed_merge(repo, "feat/edit-both", signer="alice")

    log, states = repo.read(facts=Facts(started=frozenset({"billing/b"})))
    assert log.errors == []
    assert states["billing/a"].state == "cancelled"
    assert states["billing/b"].state == "draft"
    assert not states["billing/b"].approvable


def test_signed_merge_cannot_use_key_added_in_same_merge(repo):
    repo.root_keys()
    repo.git("checkout", "-q", "-b", "feat/add-bob-and-story")
    repo.write_keys({
        "alice": {"roles": ["admin", "approver"], "keys": [{"key": repo.pub("alice")}, {"key": repo.pub("alice-spare")}]},
        "bob": {"roles": ["approver"], "keys": [{"key": repo.pub("bob")}]},
    })
    repo.commit("add bob", signer="alice")
    repo.b.plan([("billing", []), ("search", [])])
    repo.b.change("search", breakdown(deliverable("idx", covers=["search/x#Index"])))
    repo.commit("add search")
    repo.git("checkout", "-q", "main")
    _signed_merge(repo, "feat/add-bob-and-story", signer="bob")

    log, states = repo.read()
    assert log.errors == []
    assert "bob" in log.keys.people
    assert states["search/idx"].state == "draft"


def test_approve_pr_dry_run_and_signed_merge(repo, tmp_path):
    from planlib.decide import DecideError, approve_pr

    repo.root_keys()
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(repo.root), str(remote)], check=True)
    repo.git("remote", "add", "origin", str(remote))
    repo.git("fetch", "-q", "origin")
    repo.git("remote", "set-head", "origin", "main")
    repo.git("config", "gpg.format", "ssh")
    repo.git("config", "user.signingkey", str(repo.key("alice")))

    # Create a spec PR branch with a new epic + 2 covered stories.
    repo.git("checkout", "-q", "-b", "feat/pr-search")
    repo.b.specs_for_covers = True
    repo.b.plan([("billing", []), ("search", [])])
    repo.b.change("search", breakdown(
        deliverable("idx", covers=["search/x#Index"]),
        deliverable("query", covers=["search/x#Query"], depends_on=["idx"]),
    ))
    (repo.root / "openspec/changes/search/proposal.md").write_text("## Why\n\nsearch\n\n## What Changes\n\n- idx\n")
    repo.commit("add search spec")
    repo.git("checkout", "-q", "main")

    # Dry-run previews stories without advancing HEAD or leaving merge state.
    head_before = repo.git("rev-parse", "HEAD").strip()
    preview = approve_pr(
        repo.root,
        "feat/pr-search",
        root_key=repo.fp("alice"),
        fetch=False,
        dry_run=True,
        key_types=TEST_TYPES,
    )
    assert preview.dry_run is True
    assert preview.stories == ["search/idx", "search/query"]
    assert repo.git("rev-parse", "HEAD").strip() == head_before
    assert repo.git("status", "--porcelain").strip() == ""

    # Real run merges and signs in one step, notifying before touch.
    notes: list[str] = []
    done = approve_pr(
        repo.root,
        "feat/pr-search",
        root_key=repo.fp("alice"),
        fetch=False,
        key_types=TEST_TYPES,
        notify=notes.append,
    )
    assert not done.dry_run
    assert done.stories == ["search/idx", "search/query"]
    assert len(notes) == 1 and "touch your security key" in notes[0]

    log, states = repo.read()
    assert log.errors == []
    assert states["search/idx"].state == "approved"
    assert states["search/query"].state == "approved"
    assert states["search/idx"].previous == f"commit:{done.commit}"

    # Re-running against an already-merged branch fails cleanly.
    repo.git("push", "-q", "origin", "main")
    with pytest.raises(DecideError, match="already on the default branch"):
        approve_pr(
            repo.root,
            "feat/pr-search",
            root_key=repo.fp("alice"),
            fetch=False,
            key_types=TEST_TYPES,
        )


def test_approve_pr_aborts_cleanly_on_invalid_store(repo, tmp_path):
    from planlib.decide import DecideError, approve_pr

    repo.root_keys()
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(repo.root), str(remote)], check=True)
    repo.git("remote", "add", "origin", str(remote))
    repo.git("fetch", "-q", "origin")
    repo.git("remote", "set-head", "origin", "main")

    repo.git("checkout", "-q", "-b", "feat/broken")
    repo.b.plan([("billing", []), ("broken", [])])
    repo.b.change("broken", breakdown(deliverable("s1", covers=["broken/x#Missing"])))
    repo.commit("add broken spec")
    repo.git("checkout", "-q", "main")

    head_before = repo.git("rev-parse", "HEAD").strip()
    with pytest.raises(DecideError, match="failed validation"):
        approve_pr(
            repo.root,
            "feat/broken",
            root_key=repo.fp("alice"),
            fetch=False,
            show=lambda *_: {},
            key_types=TEST_TYPES,
        )
    assert repo.git("rev-parse", "HEAD").strip() == head_before
    assert repo.git("status", "--porcelain").strip() == ""
