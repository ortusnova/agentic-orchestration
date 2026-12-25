import { describe, expect, it } from "vitest";
import { renderInline, renderMarkdown, renderQuestion } from "../src/lib/markdown";

describe("markdown sanitization (XSS / DOMPurify)", () => {
  it("strips script tags, inline event handlers, SVG, iframe, form, input, img, and style tags", () => {
    const hostile = [
      `Hello <script>alert("xss")</script> world`,
      `<img src="x" onerror="alert(1)" />`,
      `<svg onload="alert(2)"><script>alert(3)</script></svg>`,
      `<iframe src="https://evil.example/frame"></iframe>`,
      `<style>body { display: none; }</style>`,
      `<form action="https://evil.example"><input name="tok" value="secret" /></form>`,
      `<div onmouseover="alert(4)" style="color:red">safe text</div>`,
    ].join("\n\n");

    const html = renderMarkdown(hostile);
    expect(html).not.toMatch(/<script/i);
    expect(html).not.toMatch(/<img/i);
    expect(html).not.toMatch(/<svg/i);
    expect(html).not.toMatch(/<iframe/i);
    expect(html).not.toMatch(/<style/i);
    expect(html).not.toMatch(/<form/i);
    expect(html).not.toMatch(/<input/i);
    expect(html).not.toMatch(/onerror|onload|onmouseover/i);
    expect(html).not.toMatch(/\bstyle=/i);
    expect(html).toContain("Hello");
    expect(html).toContain("safe text");
  });

  it("blocks javascript: and vbscript: URLs in markdown and raw anchor tags", () => {
    const md = `[click me](javascript:alert(1)) and <a href="javascript:alert(2)">raw</a> and <a href="JaVaScRiPt:alert(3)">mixed</a>`;
    const html = renderMarkdown(md);
    expect(html).not.toMatch(/javascript:/i);

    const inline = renderInline(`[bad](javascript:alert(1)) [ok](https://example.com/docs)`);
    expect(inline).not.toMatch(/javascript:/i);
    expect(inline).toContain('href="https://example.com/docs"');
  });

  it("renders safe markdown with table-scroll wrapper and noopener external links", () => {
    const md = [
      "# Heading",
      "",
      "Check [docs](https://example.com/guide) and `code`.",
      "",
      "| Col A | Col B |",
      "| --- | --- |",
      "| 1 | 2 |",
    ].join("\n");

    const html = renderMarkdown(md);
    expect(html).toContain("<h1>Heading</h1>");
    expect(html).toContain("<code>code</code>");
    expect(html).toContain('<div class="table-scroll"><table>');
    expect(html).toContain('target="_blank"');
    expect(html).toContain('rel="noopener noreferrer"');
  });

  it("renderInline restricts tags to inline formatting and strips block/unsafe tags", () => {
    const html = renderInline(`**bold** _em_ ~~del~~ \`code\` [link](https://example.com) <script>alert(1)</script> <img src=x onerror=alert(1)>`);
    expect(html).toContain("<strong>bold</strong>");
    expect(html).toContain("<em>em</em>");
    expect(html).toContain("<del>del</del>");
    expect(html).toContain("<code>code</code>");
    expect(html).toContain('rel="noopener noreferrer"');
    expect(html).not.toMatch(/<script|<img|<p>/i);
  });

  it("renderQuestion turns plain lines into separate paragraphs while keeping lists, fences, and sanitization", () => {
    const q = [
      "Done: migrated schema",
      "Question: approve rollout?",
      "- option A",
      "- option B",
      "```sh",
      "echo ok",
      "<script>alert(1)</script>",
      "```",
      "<img src=x onerror=alert(9)>",
    ].join("\n");

    const html = renderQuestion(q);
    expect(html).toContain("<p>Done: migrated schema</p>");
    expect(html).toContain("<p>Question: approve rollout?</p>");
    expect(html).toContain("<ul>");
    expect(html).toContain("<li>option A</li>");
    expect(html).toContain("<pre><code");
    expect(html).not.toMatch(/<script|onerror/i);
  });
});
