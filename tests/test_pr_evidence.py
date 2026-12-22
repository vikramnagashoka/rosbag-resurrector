"""scripts/pr_evidence.py: the repo's PR rule, the walkthrough videos' prepare and publish halves.

The script isn't part of the package (CI runs it before installing anything),
so it's loaded from its path the way test_skills.py loads scripts/.
"""
from __future__ import annotations

import importlib.util
import io
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("pr_evidence", ROOT / "scripts" / "pr_evidence.py")
pe = importlib.util.module_from_spec(_spec)
sys.modules["pr_evidence"] = pe  # dataclasses look the module up while the class is built
_spec.loader.exec_module(pe)

TEMPLATE = (ROOT / ".github" / "pull_request_template.md").read_text(encoding="utf-8")
FILLED = (
    "## What and why\n\nFixes the thing.\n\n"
    "## Evidence\n\nRan `resurrector info demo.mcap`: 3 topics.\n\n"
    "## Devil's advocate\n\n- Empty bag: fixed, test_empty_bag.\n\n"
    "## Tests\n\n12 passed.\n"
)
UI_FILE = "resurrector/dashboard/app/src/notebook/pages/HelpPage.tsx"
SPEC_FILE = "resurrector/dashboard/app/e2e/walkthrough/help-card.spec.ts"


def _with_evidence(extra: str) -> str:
    return FILLED.replace("## Evidence\n\n", f"## Evidence\n\n{extra}\n", 1)


class TestBody:
    def test_the_unfilled_template_fails_on_both_sections(self):
        # Would catch: the template's headings drifting from the check (a renamed
        # heading passes every PR), or its comments counting as content.
        problems = pe.check_body(TEMPLATE)
        assert len(problems) == 2
        assert all("empty" in p for p in problems)

    def test_the_template_filled_in_passes(self):
        body = TEMPLATE.replace("## Evidence\n", "## Evidence\n\nThe walkthrough video.\n", 1)
        body = body.replace("## Devil's advocate\n", "## Devil's advocate\n\nNone: docs only\n", 1)
        assert pe.check_body(body) == []

    def test_a_missing_section_is_named(self):
        problems = pe.check_body(FILLED.replace("## Devil's advocate", "## Review"))
        assert problems == ['The PR body has no "## Devil\'s advocate" section.']

    def test_curly_apostrophe_case_and_crlf_still_match(self):
        # GitHub's web editor sends CRLF, and editors turn ' into a curly quote.
        body = FILLED.replace("## Devil's advocate", "## devil\u2019s Advocate").replace("\n", "\r\n")
        assert pe.check_body(body) == []

    def test_a_level_three_heading_is_not_the_section(self):
        body = FILLED.replace("## Evidence", "### Evidence")
        assert any('"## Evidence"' in p for p in pe.check_body(body))

    def test_empty_or_missing_body(self):
        assert len(pe.check_body("")) == 2
        assert len(pe.check_body(None)) == 2  # GitHub sends null for an empty body

    @pytest.mark.parametrize("placeholder", ["TODO", "- TBD", "**todo**", "N/A", "...", "<fill in>", "> WIP"])
    def test_a_placeholder_is_not_content(self, placeholder):
        body = FILLED.replace("- Empty bag: fixed, test_empty_bag.", placeholder)
        assert any("Devil's advocate" in p and "placeholder" in p for p in pe.check_body(body))

    def test_an_unclosed_comment_hides_the_rest_of_the_body(self):
        # GitHub renders nothing after an unclosed <!--, so a reviewer sees no sections.
        body = "## Evidence\n\n<!-- forgot to close\n\nran it\n\n## Devil's advocate\n\nfixed\n"
        assert len(pe.check_body(body)) == 2

    def test_a_code_block_of_real_output_is_content(self):
        assert pe.check_body(FILLED.replace("Ran `resurrector info demo.mcap`: 3 topics.",
                                            "```\n$ resurrector info x.mcap\n3 topics\n```")) == []


class TestRule:
    def test_dashboard_change_without_a_walkthrough_fails_and_names_the_file(self):
        problems = pe.check_pr(FILLED, [UI_FILE, "README.md"])
        assert len(problems) == 1 and UI_FILE in problems[0] and "Walkthrough: none, because" in problems[0]

    def test_dashboard_change_with_a_walkthrough_spec_passes(self):
        assert pe.check_pr(FILLED, [UI_FILE, SPEC_FILE]) == []

    def test_only_a_spec_counts_as_a_walkthrough(self):
        # Would catch: editing the shared fixture or README passing as evidence.
        fixtures = "resurrector/dashboard/app/e2e/walkthrough/fixtures.ts"
        assert pe.check_pr(FILLED, [UI_FILE, fixtures]) != []

    @pytest.mark.parametrize("name", ["a+b.spec.ts", "Help Card.spec.ts", "help_card.spec.ts"])
    def test_a_spec_name_playwright_would_misread_is_refused(self, name):
        # Would catch: CI silently recording nothing for a spec whose path is a
        # regex that doesn't match itself (a+b.spec.ts).
        problems = pe.check_pr(FILLED, [UI_FILE, pe.WALKTHROUGH_DIR + name])
        assert len(problems) == 1 and "Rename" in problems[0]

    def test_index_html_counts_as_dashboard_source(self):
        assert pe.check_pr(FILLED, ["resurrector/dashboard/app/index.html"]) != []

    @pytest.mark.parametrize("line", [
        "Walkthrough: none, because only a CSS variable was renamed.",
        "**Walkthrough:** none, because only a CSS variable was renamed.",
        "`Walkthrough: none, because only a CSS variable was renamed.`",
        "> Walkthrough: none, because only a CSS variable was renamed.",
        "1. Walkthrough: none, because only a CSS variable was renamed.",
        "- [x] Walkthrough: none, because only a CSS variable was renamed.",
    ])
    def test_opt_out_with_a_reason_passes_in_any_markdown_dress(self, line):
        assert pe.check_pr(_with_evidence(line), [UI_FILE]) == []

    @pytest.mark.parametrize("line", [
        "Walkthrough: none, because",
        "Walkthrough: none, because <reason>",
        "Walkthrough: none, because TODO",
        "```\nWalkthrough: none, because only a CSS variable was renamed.\n```",
    ])
    def test_opt_out_without_a_real_reason_fails(self, line):
        assert pe.check_pr(_with_evidence(line), [UI_FILE]) != []

    def test_the_templates_example_opt_out_inside_its_comment_does_not_count(self):
        # Would catch: the template's own example line satisfying the rule.
        body = TEMPLATE.replace("## Devil's advocate\n", "## Devil's advocate\n\nNone: docs only\n", 1)
        body = body.replace("## Evidence\n", "## Evidence\n\nSee below.\n", 1)
        assert "Walkthrough: none, because <reason>" in body
        assert pe.check_pr(body, [UI_FILE]) != []

    def test_opt_out_outside_the_evidence_section_does_not_count(self):
        body = FILLED + "\nWalkthrough: none, because nothing visible changed.\n"
        assert pe.check_pr(body, [UI_FILE]) != []

    def test_a_change_outside_the_dashboard_needs_no_walkthrough(self):
        assert pe.check_pr(FILLED, ["resurrector/core/sync.py", "tests/test_sync.py"]) == []

    def test_specs_are_given_to_playwright_relative_to_the_app(self):
        assert pe.walkthrough_specs([UI_FILE, SPEC_FILE, "README.md"]) == ["e2e/walkthrough/help-card.spec.ts"]


class TestCheckCli:
    def test_check_reads_the_changed_files(self, tmp_path, capsys):
        # Would catch: the CLI ignoring --files-from, so CI never enforces the walkthrough half.
        (tmp_path / "body.md").write_text(FILLED)
        (tmp_path / "files.txt").write_text(UI_FILE + "\n")
        rc = pe.main(["check", "--body-file", str(tmp_path / "body.md"), "--files-from", str(tmp_path / "files.txt")])
        assert rc == 1 and "walkthrough" in capsys.readouterr().err

    def test_specs_command_prints_playwright_paths(self, tmp_path, capsys):
        (tmp_path / "files.txt").write_text(f"{UI_FILE}\n{SPEC_FILE}\n")
        assert pe.main(["specs", "--files-from", str(tmp_path / "files.txt")]) == 0
        assert capsys.readouterr().out.split() == ["e2e/walkthrough/help-card.spec.ts"]


def _bodies(command: str, cwd=None) -> list:
    return pe.pr_create_bodies(command, cwd)


class TestCommand:
    @pytest.mark.parametrize("command", [
        "gh pr view 48",
        'git commit -m "docs: gh pr create needs a body"',
        'grep -rn "gh pr create" .claude/skills',
        "rg 'gh pr create --fill' docs/",
        'echo "gh pr create --fill" >> notes.md',
        "gh pr create --help",
        "gh pr create --web",
        "echo gh pr create --fill",
        "cat > notes.md <<'EOF'\ngh pr create --fill\nEOF",
        "cat > notes.md <<EOF\nThe Devil's advocate runs first, then:\ngh pr create --fill\nEOF",
    ])
    def test_commands_that_dont_create_a_pr_are_not_checked(self, command):
        # Would catch: the hook blocking a commit message, a grep or a note that
        # mentions the command (DA-EV-02).
        assert _bodies(command) == []

    @pytest.mark.parametrize("command", [
        "gh pr create --fill",
        "git push\ngh pr create --fill",
        "git push && gh pr create --title x --fill",
        "GH_REPO=a/b command gh pr create --fill",
        "gh pr new --fill",
        "x=$(gh pr create --fill)",
    ])
    def test_a_pr_without_a_body_is_caught_wherever_it_starts(self, command):
        bodies = _bodies(command)
        assert len(bodies) == 1 and bodies[0].text == "" and pe.check_body(bodies[0].text)

    def test_heredoc_body_is_read(self):
        cmd = f'gh pr create --title "x" --body "$(cat <<\'EOF\'\n{FILLED}EOF\n)"'
        (body,) = _bodies(cmd)
        assert pe.check_body(body.text) == []

    def test_stdin_heredoc_body_is_read(self):
        (body,) = _bodies(f"gh pr create -t x -F - <<'EOF'\n{FILLED}EOF")
        assert pe.check_body(body.text) == []

    def test_literal_body_flag(self):
        (body,) = _bodies('gh pr create -t x -b "## Evidence\n\nok\n\n## Devil\'s advocate\n\nNone: docs only"')
        assert pe.check_body(body.text) == []

    @pytest.mark.parametrize("flag", ["--body-file {p}", "-F {p}", "--body-file={p}"])
    def test_body_file_is_read_relative_to_the_hooks_cwd(self, tmp_path, flag):
        (tmp_path / "body.md").write_text(FILLED)
        (body,) = _bodies("gh pr create -t x " + flag.format(p="body.md"), cwd=str(tmp_path))
        assert body.text == FILLED

    def test_body_file_paths_the_shell_would_expand(self, tmp_path, monkeypatch):
        # DA-EV-03: these are filled-in bodies the first hook blocked.
        (tmp_path / "sub").mkdir()
        (tmp_path / "sub" / "b.md").write_text(FILLED)
        monkeypatch.setenv("HOME", str(tmp_path / "sub"))
        for cmd in ['gh pr create -F "$PWD/sub/b.md"', "gh pr create -F ~/b.md",
                    "cd sub && gh pr create -F b.md", f"gh pr create -F {tmp_path}/sub/b.md"]:
            (body,) = _bodies(cmd, cwd=str(tmp_path))
            assert body.text == FILLED, cmd

    @pytest.mark.parametrize("command", [
        "cat filled.md | gh pr create -F -",
        'gh pr create -t x --body "$BODY"',
        "gh pr create -F $NOTES/b.md",
        "gh pr create -F missing.md",
    ])
    def test_a_body_the_command_line_doesnt_show_is_unknown_not_blocked(self, command, tmp_path):
        (body,) = _bodies(command, cwd=str(tmp_path))
        assert body.text is None and body.why_unknown

    def _hook(self, monkeypatch, capsys, command: str, cwd: str = "/") -> tuple[int, str, str]:
        event = {"tool_name": "Bash", "tool_input": {"command": command}, "cwd": cwd}
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(event)))
        rc = pe.main(["check-command", "--hook"])
        out, err = capsys.readouterr()
        return rc, out, err

    def test_hook_blocks_a_pr_without_the_sections(self, monkeypatch, capsys):
        rc, _, err = self._hook(monkeypatch, capsys, "gh pr create --fill")
        assert rc == 2 and "Evidence" in err and "--body-file" in err

    @pytest.mark.parametrize("command", ["ls -la", 'git commit -m "gh pr create"', "cat b.md | gh pr create -F -"])
    def test_hook_is_silent_when_it_has_nothing_to_block(self, monkeypatch, capsys, command):
        # It runs on every Bash call; output there would be noise in every session.
        assert self._hook(monkeypatch, capsys, command) == (0, "", "")

    def test_hook_lets_a_filled_body_through(self, monkeypatch, capsys, tmp_path):
        (tmp_path / "b.md").write_text(FILLED)
        rc, _, _ = self._hook(monkeypatch, capsys, "gh pr create -F b.md", cwd=str(tmp_path))
        assert rc == 0


SHA = "0123456789abcdef0123456789abcdef01234567"
STEM = "library-to-health--opens-a-bag-1a2b3c4d"
GIF = b"GIF89a" + b"\0" * 26
MP4 = b"\0\0\0\x18ftypisom" + b"\0" * 20


def _clip_entry(stem=STEM, **kw) -> dict:
    entry = {"stem": stem, "spec": "e2e/walkthrough/library-to-health.spec.ts", "title": "opens a bag",
             "status": "passed", "retry": 0, "mp4": f"{stem}.mp4", "gif": f"{stem}.gif", "converted": True}
    entry.update(kw)
    return entry


def _prepared(folder: Path, pr=49, clips=None) -> Path:
    """A folder as prepare leaves it."""
    clips = [_clip_entry()] if clips is None else clips
    folder.mkdir(parents=True, exist_ok=True)
    (folder / pe.MANIFEST).write_text(json.dumps({"pr": pr, "sha": SHA, "clips": clips}))
    for c in clips:
        if isinstance(c, dict) and pe._STEM.match(str(c.get("stem"))):
            (folder / f"{c['stem']}.gif").write_bytes(GIF)
            (folder / f"{c['stem']}.mp4").write_bytes(MP4)
    return folder


class TestCollect:
    @staticmethod
    def clip(tmp_path, stem="a--b", status="passed", spec="e2e/walkthrough/a.spec.ts", retry=0):
        (tmp_path / f"{stem}.webm").write_bytes(b"webm")
        (tmp_path / f"{stem}.json").write_text(json.dumps({"spec": spec, "title": stem, "status": status,
                                                           "retry": retry}))

    def test_collect_keeps_only_the_prs_specs_and_skips_missing_videos(self, tmp_path):
        self.clip(tmp_path, "a--one", spec="e2e/walkthrough/a.spec.ts")
        self.clip(tmp_path, "b--two", spec="e2e/walkthrough/b.spec.ts")
        (tmp_path / "c--three.json").write_text(json.dumps({"spec": "e2e/walkthrough/c.spec.ts"}))
        clips = pe.collect(tmp_path, ["e2e/walkthrough/a.spec.ts", "e2e/walkthrough/c.spec.ts"])
        assert [c.stem for c in clips] == ["a--one"]

    def test_collect_ignores_a_clip_with_no_spec_when_filtering(self, tmp_path):
        self.clip(tmp_path, "x--y", spec="")
        assert pe.collect(tmp_path, ["e2e/walkthrough/a.spec.ts"]) == []

    def test_a_half_written_json_is_skipped_with_a_note(self, tmp_path):
        self.clip(tmp_path, "a--one")
        (tmp_path / "b--two.webm").write_bytes(b"w")
        (tmp_path / "b--two.json").write_text('{"spec": "e2e/walk')
        notes: list[str] = []
        assert [c.stem for c in pe.collect(tmp_path, None, notes)] == ["a--one"]
        assert notes and "b--two.json" in notes[0]


class TestPrepare:
    @pytest.fixture(autouse=True)
    def _fake_ffmpeg(self, monkeypatch):
        def mp4(src, dest):
            if "truncated" in src.name:
                raise pe.EvidenceError("ffmpeg failed (1): moov atom not found")
            dest.write_bytes(MP4)
            return dest

        def gif(src, dest):
            if "huge" in src.name:
                return None
            dest.write_bytes(GIF)
            return dest

        monkeypatch.setattr(pe, "to_mp4", mp4)
        monkeypatch.setattr(pe, "to_gif", gif)

    def _prepare(self, videos, out):
        return pe.main(["prepare", "--videos", str(videos), "--out", str(out), "--pr", "49", "--sha", SHA])

    def test_what_prepare_writes_publish_accepts(self, tmp_path):
        # Would catch: the two halves drifting apart (a field renamed on one side),
        # which leaves every PR without its videos and no failing test.
        (tmp_path / "v").mkdir()
        TestCollect.clip(tmp_path / "v", STEM, spec="e2e/walkthrough/library-to-health.spec.ts")
        assert self._prepare(tmp_path / "v", tmp_path / "out") == 0
        clips, notes = pe.load_manifest(tmp_path / "out")
        assert notes == []
        (c,) = clips
        assert (c.stem, c.spec, c.mp4, c.gif, c.converted) == (
            STEM, "e2e/walkthrough/library-to-health.spec.ts", f"{STEM}.mp4", f"{STEM}.gif", True)
        assert pe._file_problem(tmp_path / "out" / c.gif, "gif") is None
        assert pe._file_problem(tmp_path / "out" / c.mp4, "mp4") is None
        # Kept for a human reading the artifact; publish never reads it.
        assert json.loads((tmp_path / "out" / pe.MANIFEST).read_text())["pr"] == 49

    def test_one_broken_clip_keeps_the_others(self, tmp_path, capsys):
        # Would catch: a run killed mid-recording losing every clip's video (DA-EV-05).
        (tmp_path / "v").mkdir()
        TestCollect.clip(tmp_path / "v", "a--good-1a2b3c4d")
        TestCollect.clip(tmp_path / "v", "b--truncated-1a2b3c4d")
        assert self._prepare(tmp_path / "v", tmp_path / "out") == 0
        clips, _ = pe.load_manifest(tmp_path / "out")
        assert [(c.stem, c.converted, c.mp4) for c in clips] == [
            ("a--good-1a2b3c4d", True, "a--good-1a2b3c4d.mp4"), ("b--truncated-1a2b3c4d", False, None)]
        assert "moov atom" in capsys.readouterr().err

    def test_a_gif_too_big_to_show_leaves_the_mp4(self, tmp_path):
        (tmp_path / "v").mkdir()
        TestCollect.clip(tmp_path / "v", "a--huge-1a2b3c4d")
        self._prepare(tmp_path / "v", tmp_path / "out")
        (c,), _ = pe.load_manifest(tmp_path / "out")
        assert c.mp4 and c.gif is None
        assert "over 5 MB, so only the mp4" in pe.render_comment([c], SHA, "o/r", None, [])


class TestManifest:
    """The prepared folder comes from a PR's run: every field is hostile until checked."""

    @pytest.mark.parametrize("content", ["", "[]", '{"clips": "x"}', '"just a string"'])
    def test_an_unusable_manifest_yields_no_clips(self, tmp_path, content):
        (tmp_path / pe.MANIFEST).write_text(content or "null")
        assert pe.load_manifest(tmp_path) == ([], [])

    def test_bad_fields_are_dropped_not_passed_on(self, tmp_path):
        # Would catch: a path, a status or a retry count from the PR's run
        # reaching the upload or the comment unchecked.
        _prepared(tmp_path, clips=[
            _clip_entry(stem="../../etc/passwd"),
            _clip_entry(spec="../../../../.github/workflows/ci.yml", status="<b>ok</b>", retry="1",
                        mp4="../secret.mp4", gif=f"{STEM}.gif", converted="no"),
            "not a dict",
        ])
        (c,), notes = pe.load_manifest(tmp_path)
        assert (c.spec, c.status, c.retry, c.mp4, c.gif, c.converted) == ("", "unknown", 0, None, f"{STEM}.gif", True)
        assert notes == ["Clip 1 had no valid name, so it was skipped.", "Clip 3 had no valid name, so it was skipped."]

    def test_more_clips_than_the_cap_are_cut_with_a_note(self, tmp_path):
        stems = [f"a--clip-{i:08x}" for i in range(pe.MAX_CLIPS + 3)]
        _prepared(tmp_path, clips=[_clip_entry(stem=s) for s in stems])
        clips, notes = pe.load_manifest(tmp_path)
        assert len(clips) == pe.MAX_CLIPS and notes == [f"Only the first {pe.MAX_CLIPS} of {len(stems)} clips are shown."]

    def test_a_huge_linked_or_missing_manifest_is_not_read(self, tmp_path, monkeypatch):
        _prepared(tmp_path / "big")
        monkeypatch.setattr(pe, "MANIFEST_MAX_BYTES", 10)
        with pytest.raises(pe.EvidenceError, match="not reading it"):
            pe.load_manifest(tmp_path / "big")
        (tmp_path / "link").mkdir()
        (tmp_path / "link" / pe.MANIFEST).symlink_to(tmp_path / "big" / pe.MANIFEST)
        with pytest.raises(pe.EvidenceError, match="made no manifest"):
            pe.load_manifest(tmp_path / "link")
        (tmp_path / "bad").mkdir()
        (tmp_path / "bad" / pe.MANIFEST).write_bytes(b"\xff\xfe{")
        with pytest.raises(pe.EvidenceError, match="isn't JSON"):
            pe.load_manifest(tmp_path / "bad")

    @pytest.mark.parametrize("kind, data, problem", [
        ("gif", b"<html><script>", "isn't a GIF"),
        ("mp4", b"GIF89a" + b"\0" * 10, "isn't an mp4"),
        ("gif", b"", "empty"),
    ])
    def test_a_file_must_be_what_its_name_says(self, tmp_path, kind, data, problem):
        path = tmp_path / f"x.{kind}"
        path.write_bytes(data)
        assert problem in pe._file_problem(path, kind)

    def test_a_linked_or_oversized_file_is_refused(self, tmp_path, monkeypatch):
        (tmp_path / "real.gif").write_bytes(GIF)
        (tmp_path / "link.gif").symlink_to(tmp_path / "real.gif")
        assert pe._file_problem(tmp_path / "link.gif", "gif") == "the file is missing"
        monkeypatch.setattr(pe, "GIF_MAX_BYTES", 2**20)
        (tmp_path / "big.gif").write_bytes(GIF + b"\0" * 2**21)
        assert "over the 1 MB limit" in pe._file_problem(tmp_path / "big.gif", "gif")


class TestComment:
    def test_comment_marks_failures_flakes_and_shows_the_gif(self):
        ok = pe.Clip("a-00000000", "e2e/walkthrough/a.spec.ts", "opens a bag", "passed", mp4="a.mp4", gif="a.gif",
                     mp4_url="https://x/a.mp4", gif_url="https://x/a.gif", mp4_bytes=3 * 2**20 + 2**19)
        bad = pe.Clip("b-00000000", "e2e/walkthrough/b.spec.ts", "plots", "timedOut", converted=False)
        flaky = pe.Clip("c-00000000", "", "exports", "passed", retry=1, mp4="c.mp4", gif="c.gif",
                        mp4_url="https://x/c.mp4", gif_url="https://x/c.gif")
        body = pe.render_comment([ok, bad, flaky], SHA, "o/r", "https://run", [])
        assert body.startswith(pe.COMMENT_MARKER) and "0123456" in body
        assert "**`opens a bag`** in `e2e/walkthrough/a.spec.ts`: passed" in body
        assert "**TIMEDOUT**" in body and "couldn't be converted" in body
        assert "**`exports`**: **FLAKY**: passed on retry 1" in body
        assert "![a-00000000](https://x/a.gif)" in body and "[Full video (mp4, 3.5 MB, downloads)](https://x/a.mp4)" in body
        assert "[recording run](https://run)" in body and "https://github.com/o/r/releases/tag/walkthroughs" in body

    @pytest.mark.parametrize("title", [
        "@octocat look",
        "[click](https://evil.example) ![x](https://evil.example/pixel.gif)",
        "<img src=x onerror=alert(1)> <details open>",
        "a ``` fence `tick`",
        "line one\n## Not a heading\r\n<!-- -->",
        "right\u202eto left",
    ])
    def test_a_title_from_the_pr_renders_as_plain_text(self, title):
        # Would catch: a PR's test title pinging people, linking, loading a
        # tracking image or adding HTML through a comment the bot posts.
        c = pe.Clip(STEM, "", title, "passed")
        line = pe.render_comment([c], SHA, "o/r", None, []).splitlines()[3]
        span = line[len("**`"):line.index("`**")]
        assert line.startswith("**`") and "`" not in span and "\n" not in span and "\u202e" not in span

    def test_a_long_or_empty_title_is_capped_or_replaced_by_the_name(self):
        assert len(pe._code("x" * 5000)) == pe.TITLE_CAP + 2
        c = pe.Clip(STEM, "", " \n\t", "passed")
        assert f"**`{STEM}`**" in pe.render_comment([c], SHA, "o/r", None, [])


class _FakeGh:
    def __init__(self, comments: list[dict]):
        self.comments, self.calls = comments, []

    def __call__(self, args, payload=None):
        self.calls.append((args, payload))
        if "--paginate" in args:
            return "\n".join(json.dumps(c) for c in self.comments) + "\n"
        return "{}"


class TestPostComment:
    MARKED = pe.COMMENT_MARKER + "\n### Walkthrough videos for abc"

    def test_the_bots_earlier_comment_is_updated(self):
        gh = _FakeGh([{"id": 5, "login": "someone", "head": "lgtm"},
                      {"id": 7, "login": pe.BOT_LOGIN, "head": self.MARKED}])
        assert pe.post_comment("o/r", 1, "new", gh=gh) == "updated"
        args, payload = gh.calls[-1]
        assert "PATCH" in args and args[3].endswith("/issues/comments/7") and payload == {"body": "new"}

    def test_someone_elses_marker_comment_is_never_touched(self):
        # Would catch: an outsider posting the marker first and getting the
        # evidence written into a comment they can edit (DA-EV-01).
        gh = _FakeGh([{"id": 3, "login": "outsider", "head": self.MARKED}])
        assert pe.post_comment("o/r", 1, "new", gh=gh) == "posted"
        args, _ = gh.calls[-1]
        assert "POST" in args and args[3] == "repos/o/r/issues/1/comments"
        assert not any("PATCH" in a for a, _ in gh.calls)


PR49 = {"number": 49, "sha": SHA, "repo": "o/r", "author": "OWNER", "labels": []}
ARTIFACT = "https://github.com/o/r/actions/runs/1/artifacts/2"


class _ReleaseGh:
    """Stands in for gh in publish: the PR lookup, its files, the pre-release, uploads, deletes, the comment."""

    def __init__(self, prs=None, release=True, assets=None, fail_upload=(), files=()):
        self.prs = [PR49] if prs is None else prs
        self.release, self.assets, self.fail_upload = release, dict(assets or {}), set(fail_upload)
        self.files = list(files)
        self.calls, self.uploaded, self.deleted, self.comments = [], [], [], {}

    def __call__(self, args, payload=None):
        self.calls.append(args)
        if args[:3] == ["api", "-X", "GET"] and args[3].endswith("/pulls"):
            return "".join(json.dumps(p) + "\n" for p in self.prs)
        if args[0] == "api" and args[1].endswith("/files"):
            return "".join(f + "\n" for f in self.files)
        if args[0] == "api" and "/releases/tags/" in args[1]:
            if not self.release:
                raise pe.EvidenceError("gh api repos/o/r/releases/tags/walkthroughs failed: gh: Not Found (HTTP 404)")
            return "77\n"
        if args[:2] == ["release", "create"]:
            self.release = True
            return ""
        if args[0] == "api" and args[1].endswith("/releases/77/assets"):
            return "".join(f"{i} {n}\n" for n, i in self.assets.items())
        if args[:2] == ["release", "upload"]:
            path = Path(args[3])
            if path.name in self.fail_upload:
                raise pe.EvidenceError("gh release upload failed: HTTP 502")
            self.uploaded.append((path.name, path.read_bytes()[:6]))
            return ""
        if args[:3] == ["api", "-X", "DELETE"]:
            self.deleted.append(int(args[3].rsplit("/", 1)[1]))
            return ""
        if "--paginate" in args:  # the PR's comments
            return ""
        if args[:3] == ["api", "-X", "POST"]:
            self.comments[int(args[3].split("/")[-2])] = payload["body"]
            return "{}"
        raise AssertionError(f"unexpected gh call: {args}")

    @property
    def comment(self):
        return self.comments.get(49)


class TestPublish:
    @pytest.fixture(autouse=True)
    def _in_actions(self, monkeypatch):
        monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
        monkeypatch.setenv("GITHUB_ACTIONS", "true")

    @staticmethod
    def args(folder, **kw):
        base = dict(dir=str(folder), repo="o/r", head_sha=SHA, head_repo="o/r", head_branch="feature",
                    run_url="https://run", artifact_url=ARTIFACT, conclusion="success", yes=False)
        base.update(kw)
        return SimpleNamespace(**base)

    def run(self, folder, gh, **kw):
        return pe.publish(self.args(folder, **kw), gh=gh)

    def test_uploads_both_files_and_links_them(self, tmp_path):
        gh = _ReleaseGh()
        assert self.run(_prepared(tmp_path), gh) == 0
        gif, mp4 = f"pr49-0123456-{STEM}.gif", f"pr49-0123456-{STEM}.mp4"
        assert gh.uploaded == [(gif, GIF[:6]), (mp4, MP4[:6])]
        assert f"![{STEM}](https://github.com/o/r/releases/download/walkthroughs/{gif})" in gh.comment
        assert f"[Full video (mp4, 1 KB, downloads)](https://github.com/o/r/releases/download/walkthroughs/{mp4})" in gh.comment
        assert "(result: success)" in gh.comment

    def test_the_pr_is_found_from_the_event_and_the_manifests_number_is_ignored(self, tmp_path):
        # Would catch: a fork PR's run writing another PR's number into its
        # manifest and getting its video posted on that PR.
        gh = _ReleaseGh()
        self.run(_prepared(tmp_path, pr=7), gh)
        (lookup,) = [a for a in gh.calls if a[:3] == ["api", "-X", "GET"]]
        assert lookup[3] == "repos/o/r/pulls" and "head=o:feature" in lookup and "state=open" in lookup
        assert list(gh.comments) == [49] and all(n.startswith("pr49-") for n, _ in gh.uploaded)

    @pytest.mark.parametrize("pr", [
        dict(PR49, sha="f" * 40),          # a newer push
        dict(PR49, repo="someone/r"),      # the same commit and branch name, from another repo
    ])
    def test_only_a_pr_whose_head_was_recorded_gets_the_videos(self, tmp_path, pr):
        gh = _ReleaseGh(prs=[pr])
        assert self.run(_prepared(tmp_path), gh) == 0
        assert gh.uploaded == [] and gh.comments == {} and gh.deleted == []

    @pytest.mark.parametrize("author", ["CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR", "NONE"])
    def test_outside_authors_get_the_artifact_link_and_no_files(self, tmp_path, author):
        # Would catch: anyone's fork PR putting files on this repo's release (DA-PUB-01).
        gh = _ReleaseGh(prs=[dict(PR49, author=author)])
        self.run(_prepared(tmp_path), gh)
        assert gh.uploaded == [] and gh.deleted == []
        assert not any("release" in " ".join(a) for a in gh.calls)
        assert f"[run artifact]({ARTIFACT})" in gh.comment and "walkthrough-ok" in gh.comment
        assert "releases/download" not in gh.comment

    def test_a_maintainers_label_lets_an_outside_pr_through(self, tmp_path):
        gh = _ReleaseGh(prs=[dict(PR49, author="CONTRIBUTOR", labels=["bug", pe.APPROVE_LABEL])])
        self.run(_prepared(tmp_path), gh)
        assert len(gh.uploaded) == 2

    def test_the_pre_release_is_made_on_first_use(self, tmp_path):
        gh = _ReleaseGh(release=False)
        self.run(_prepared(tmp_path), gh)
        (create,) = [a for a in gh.calls if a[:2] == ["release", "create"]]
        assert create[2] == "walkthroughs" and "--prerelease" in create and "--latest=false" in create
        assert not pe.RELEASE_TAG.startswith("v")  # build-packages.yml and publish-pypi.yml run on v* tags

    def test_files_that_fail_the_checks_are_not_uploaded(self, tmp_path):
        folder = _prepared(tmp_path)
        (folder / f"{STEM}.gif").write_bytes(b"<html>")
        gh = _ReleaseGh()
        self.run(folder, gh)
        assert [n for n, _ in gh.uploaded] == [f"pr49-0123456-{STEM}.mp4"]
        assert "The gif failed publish's checks (the file isn't a GIF)" in gh.comment

    def test_this_prs_older_files_go_after_the_comment_and_no_one_elses(self, tmp_path):
        # Would catch: deleting another PR's files (pr4- is a prefix of pr49-),
        # or deleting before the comment moved off the old links.
        gh = _ReleaseGh(assets={"pr49-fffffff-old.gif": 5, "pr4-fffffff-x.gif": 6, "pr490-fffffff-y.gif": 7})
        self.run(_prepared(tmp_path), gh)
        assert gh.deleted == [5]
        order = [" ".join(a[:3]) for a in gh.calls]
        assert order.index("api -X POST") < order.index("api -X DELETE")

    def test_when_nothing_uploads_the_old_files_stay(self, tmp_path):
        # Would catch: every upload failing and the PR losing its last working video too (DA-PUB-02).
        gh = _ReleaseGh(assets={"pr49-fffffff-old.gif": 5},
                        fail_upload={f"pr49-0123456-{STEM}.gif", f"pr49-0123456-{STEM}.mp4"})
        assert self.run(_prepared(tmp_path), gh) == 0
        assert gh.deleted == [] and f"Uploading the gif failed; it's in the [run artifact]({ARTIFACT})" in gh.comment

    def test_a_rerun_of_the_same_commit_replaces_its_files(self, tmp_path):
        gif = f"pr49-0123456-{STEM}.gif"
        gh = _ReleaseGh(assets={gif: 9})
        self.run(_prepared(tmp_path), gh)
        assert gh.deleted == [9] and gif in [n for n, _ in gh.uploaded]

    def test_near_the_release_cap_the_oldest_other_prs_files_go_first(self, tmp_path, monkeypatch):
        monkeypatch.setattr(pe, "ASSET_BUDGET", 3)
        gh = _ReleaseGh(assets={"pr49-fffffff-old.gif": 1, "pr2-fffffff-b.gif": 3, "pr1-fffffff-a.gif": 2,
                                "pr3-fffffff-c.gif": 4})
        self.run(_prepared(tmp_path), gh)
        # 4 files + 2 new - 3 = 3 over: pr1, pr2 and pr3, oldest first. This PR's
        # old file is the oldest of all but stays until the comment has moved off it.
        assert gh.deleted == [2, 3, 4, 1]

    def test_a_pr_that_changes_the_recording_says_so(self, tmp_path):
        # Would catch: a PR that edits the fixture or the workflow reporting its
        # own "passed" as if CI had judged it (DA-PUB-06).
        gh = _ReleaseGh(files=["README.md", "resurrector/dashboard/app/e2e/walkthrough/fixtures.ts"])
        self.run(_prepared(tmp_path), gh, conclusion="<b>made up</b>")
        assert "This PR changes how the videos are recorded (`resurrector/dashboard/app/e2e/walkthrough/fixtures.ts`)" in gh.comment
        assert "made up" not in gh.comment and "(result:" not in gh.comment

    def test_a_broken_manifest_is_a_warning_not_a_red_x_on_main(self, tmp_path, capsys):
        # Would catch: a fork PR failing main's publish run on purpose (DA-PUB-05).
        gh = _ReleaseGh()
        assert self.run(tmp_path, gh) == 0
        assert "::warning::Nothing published" in capsys.readouterr().out and gh.calls == []

    def test_outside_actions_it_writes_only_with_yes(self, tmp_path, monkeypatch):
        # Would catch: a local run writing to the real repo by accident (how the
        # devil's advocate's probe ended up on #49).
        monkeypatch.delenv("GITHUB_ACTIONS")
        gh = _ReleaseGh()
        with pytest.raises(pe.EvidenceError, match="--yes"):
            self.run(_prepared(tmp_path), gh)
        assert gh.calls == []
        assert self.run(_prepared(tmp_path), gh, yes=True) == 0 and gh.uploaded

    def test_gh_is_looked_up_when_called(self, tmp_path, monkeypatch):
        # Would catch: a default argument binding the real gh at import, so a
        # test that swaps pe._gh still writes to GitHub.
        gh = _ReleaseGh()
        monkeypatch.setattr(pe, "_gh", gh)
        assert pe.main(["publish", "--dir", str(_prepared(tmp_path)), "--repo", "o/r", "--head-sha", SHA,
                        "--head-repo", "o/r", "--head-branch", "feature"]) == 0
        assert gh.uploaded and gh.comment

    @pytest.mark.parametrize("kw", [
        dict(head_sha="0123456"), dict(head_repo="o/r; rm -rf /"), dict(head_branch=""),
        dict(head_branch="a\nb"), dict(artifact_url="https://evil.example/x"),
    ])
    def test_arguments_from_the_event_are_checked(self, tmp_path, kw):
        with pytest.raises(pe.EvidenceError):
            self.run(_prepared(tmp_path), _ReleaseGh(), **kw)


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="ffmpeg not installed")
class TestConvert:
    @pytest.fixture
    def clip(self, tmp_path) -> Path:
        src = tmp_path / "src.avi"
        subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=duration=2:size=320x200:rate=10",
                        "-c:v", "mpeg4", str(src)], check=True)
        return src

    def test_mp4_and_gif(self, clip, tmp_path):
        mp4 = pe.to_mp4(clip, tmp_path / "out.mp4")
        gif = pe.to_gif(clip, tmp_path / "out.gif")
        assert mp4.stat().st_size > 0 and gif is not None and gif.read_bytes()[:6] in (b"GIF89a", b"GIF87a")

    def test_the_smaller_step_is_tried_before_giving_up(self, clip, tmp_path):
        first = pe.to_gif(clip, tmp_path / "first.gif").stat().st_size
        second = pe.to_gif(clip, tmp_path / "second.gif", max_bytes=first - 1)
        assert second is not None and second.stat().st_size < first

    def test_a_gif_that_never_fits_is_dropped(self, clip, tmp_path):
        assert pe.to_gif(clip, tmp_path / "out.gif", max_bytes=10) is None
        assert not (tmp_path / "out.gif").exists()


class TestWorkflows:
    """The workflows call the script; these pin the calls that carry the rule and who can write."""

    @staticmethod
    def load(name: str):
        wf = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())
        (job,) = wf["jobs"].values()
        return {s.get("name", ""): s for s in job["steps"]}, wf, job

    @staticmethod
    def runs(steps: dict) -> str:
        return "\n".join(s.get("run", "") for s in steps.values())

    def test_the_check_gets_the_changed_files_and_the_live_body(self):
        steps, wf, _ = self.load("pr-evidence.yml")
        run = self.runs(steps)
        assert "pr_evidence.py check --body-file" in run and "--files-from" in run
        # Fetched at run time: a re-run checks today's body, and no env-size limit.
        assert ".body" in run and "PR_BODY" not in run
        assert "edited" in wf[True]["pull_request"]["types"]  # YAML 1.1 reads the `on` key as True

    def test_the_recording_takes_specs_from_the_script_and_never_runs_on_edits(self):
        steps, wf, _ = self.load("pr-walkthrough.yml")
        # The folder and name rules live in the script only; the workflow mustn't pick specs itself.
        assert "pr_evidence.py specs --files-from" in self.runs(steps) and "e2e/walkthrough" not in self.runs(steps)
        assert "edited" not in wf[True]["pull_request"]["types"]

    def test_the_recording_job_can_write_nothing(self):
        # Would catch: write access or a secret coming back to the job that
        # runs the PR's code and npm's dependency tree.
        _, wf, job = self.load("pr-walkthrough.yml")
        assert wf["permissions"] == {"contents": "read"}
        assert job["permissions"] == {"contents": "read", "pull-requests": "read"}
        assert job["timeout-minutes"] <= 30
        assert "secrets." not in (ROOT / ".github" / "workflows" / "pr-walkthrough.yml").read_text()

    def test_the_recording_records_the_prs_own_commit_and_keeps_no_token(self):
        steps, _, _ = self.load("pr-walkthrough.yml")
        checkout = next(s for s in steps.values() if str(s.get("uses", "")).startswith("actions/checkout"))
        assert checkout["with"]["ref"] == "${{ github.event.pull_request.head.sha }}"
        assert checkout["with"]["persist-credentials"] is False

    def test_cancelled_recordings_hand_on_nothing(self):
        steps, _, _ = self.load("pr-walkthrough.yml")
        for name in ("Prepare the videos", "Upload the videos"):
            assert "!cancelled()" in steps[name]["if"] and "always()" not in steps[name]["if"]
        assert "pr_evidence.py prepare" in steps["Prepare the videos"]["run"]
        assert steps["Upload the videos"]["with"]["overwrite"] is True  # a re-run replaces the artifact

    def test_publish_follows_the_recording_by_name(self):
        # Would catch: renaming either side and the videos silently never posting.
        rec_steps, rec, _ = self.load("pr-walkthrough.yml")
        pub_steps, pub, _ = self.load("pr-walkthrough-publish.yml")
        assert pub[True] == {"workflow_run": {"workflows": [rec["name"]], "types": ["completed"]}}
        artifact = rec_steps["Upload the videos"]["with"]["name"]
        assert pub_steps["Download the recording's videos"]["with"]["name"] == artifact
        assert f'select(.name == "{artifact}"' in pub_steps["Find the recording's videos"]["run"]

    def test_publish_runs_mains_code_only(self):
        # Would catch: the job that can write checking out the PR, running a
        # script from the artifact, installing anything, or unpacking the
        # artifact over main's files (DA-PUB-03 found the looser version of
        # this test passing with each of those).
        steps, wf, job = self.load("pr-walkthrough-publish.yml")
        assert wf["permissions"] == {}
        assert job["permissions"] == {"actions": "read", "contents": "write", "pull-requests": "write"}
        assert job["timeout-minutes"] <= 10
        assert job["if"] == ("github.event.workflow_run.event == 'pull_request' && "
                             "github.event.workflow_run.conclusion != 'cancelled' && "
                             "github.event.workflow_run.conclusion != 'skipped'")
        uses = [s["uses"] for s in steps.values() if "uses" in s]
        assert uses == ["actions/checkout@v4", "actions/download-artifact@v4"]
        (checkout,) = [s for s in steps.values() if s.get("uses") == "actions/checkout@v4"]
        assert checkout["with"] == {"ref": "${{ github.event.repository.default_branch }}", "persist-credentials": False}
        download = steps["Download the recording's videos"]["with"]
        assert download["path"] == "${{ runner.temp }}/walkthrough"
        assert download["run-id"] == "${{ github.event.workflow_run.id }}"
        publish = steps["Publish the videos on the PR"]
        assert publish["run"] == (
            'python3 -I scripts/pr_evidence.py publish --dir "$RUNNER_TEMP/walkthrough" '
            '--repo "$GITHUB_REPOSITORY" --head-sha "$HEAD_SHA" --head-repo "$HEAD_REPO" '
            '--head-branch "$HEAD_BRANCH" --run-url "$RUN_URL" --artifact-url "$ARTIFACT_URL" '
            '--conclusion "$CONCLUSION"')
        assert publish["env"]["HEAD_SHA"] == "${{ github.event.workflow_run.head_sha }}"
        assert publish["env"]["HEAD_REPO"] == "${{ github.event.workflow_run.head_repository.full_name }}"
        assert publish["env"]["HEAD_BRANCH"] == "${{ github.event.workflow_run.head_branch }}"
        run = self.runs(steps)
        for word in ("npm", "npx", "pip", "playwright", "bun", "make", "PYTHONPATH"):
            assert not re.search(rf"\b{word}\b", run), word
        assert "secrets." not in (ROOT / ".github" / "workflows" / "pr-walkthrough-publish.yml").read_text()

    @pytest.mark.parametrize("name", ["pr-walkthrough.yml", "pr-walkthrough-publish.yml", "pr-evidence.yml"])
    def test_event_values_reach_shell_only_through_env(self, name):
        # Would catch: a branch or repo name from a PR (attacker-chosen) pasted
        # into a shell script with ${{ }} and run as code.
        steps, _, _ = self.load(name)
        for step in steps.values():
            assert "${{" not in step.get("run", ""), step.get("name")

    def test_playwright_reads_walkthroughs_from_the_scripts_folder(self):
        config = (ROOT / "resurrector" / "dashboard" / "app" / "playwright.config.ts").read_text()
        assert pe.WALKTHROUGH_DIR.startswith(pe.APP_DIR)
        assert f"testDir: './{pe.WALKTHROUGH_DIR[len(pe.APP_DIR):].rstrip('/')}'" in config

    def test_the_recording_files_named_in_the_comment_exist(self):
        for path in pe.RECORDING_FILES:
            assert (ROOT / path).is_file(), path
