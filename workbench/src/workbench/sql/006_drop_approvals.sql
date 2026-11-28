-- People's decisions are signed records in the spec store (spec store
-- plan-decisions-in-git, design D11): the workbench keeps none. The
-- approvals and re-reviews it held count for nothing, and nothing in them
-- is imported.
DROP TABLE approvals;
DROP TABLE rereviews;
