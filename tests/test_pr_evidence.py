"""scripts/pr_evidence.py: the repo's PR rule, the evidence comment, the Dropbox client.

The script isn't part of the package (CI runs it before installing anything),
so it's loaded from its path the way test_skills.py loads scripts/.
"""
from __future__ import annotations

import importlib.util
import io
import json
import shutil
import subprocess
import sys
import urllib.error
from pathlib import Path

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
        body = FILLED.replace("## Devil's advocate", "## devil’s Advocate").replace("\n", "\r\n")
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


class TestComment:
    def test_raw_url_keeps_the_link_key(self):
        url = "https://www.dropbox.com/scl/fi/abc/clip.gif?rlkey=k1&dl=0"
        assert pe.raw_url(url) == "https://www.dropbox.com/scl/fi/abc/clip.gif?rlkey=k1&raw=1"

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

    def test_comment_marks_failures_flakes_and_shows_the_gif(self, tmp_path):
        ok = pe.Clip("a", "e2e/walkthrough/a.spec.ts", "opens a bag", "passed", tmp_path / "a.webm",
                     mp4_url="https://x/a.mp4", gif_url="https://x/a.gif?raw=1")
        bad = pe.Clip("b", "e2e/walkthrough/b.spec.ts", "plots", "timedOut", tmp_path / "b.webm")
        flaky = pe.Clip("c", "e2e/walkthrough/c.spec.ts", "exports", "passed", tmp_path / "c.webm", retry=1)
        body = pe.render_comment([ok, bad, flaky], "0123456789abcdef", "https://art", None, "used", [])
        assert body.startswith(pe.COMMENT_MARKER)
        assert "0123456" in body and "**TIMEDOUT**" in body and "**FLAKY**: passed on retry 1" in body
        assert "![opens a bag](https://x/a.gif?raw=1)" in body and "[Full video (mp4)](https://x/a.mp4)" in body

    @pytest.mark.parametrize("state, phrase", [("missing", "isn't configured"), ("failed", "The videos are in")])
    def test_comment_says_why_the_videos_are_only_in_the_artifact(self, state, phrase):
        body = pe.render_comment([], "abc", "https://art", None, state, [])
        assert phrase in body and "https://art" in body
        if state == "failed":
            assert "isn't configured" not in body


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


class _FakeDropbox:
    """Stands in for urllib.request.urlopen; answers by URL path."""

    def __init__(self, answers: dict):
        self.answers, self.requests = answers, []

    def __call__(self, req, timeout=None):
        self.requests.append(req)
        path = req.full_url.split(".com", 1)[1]
        status, payload = self.answers[path]
        body = json.dumps(payload).encode()
        if status != 200:
            raise urllib.error.HTTPError(req.full_url, status, "err", {}, io.BytesIO(body))
        return io.BytesIO(body)


class TestDropbox:
    TOKEN = (200, {"access_token": "short-lived"})

    def _box(self, monkeypatch, answers):
        fake = _FakeDropbox({"/oauth2/token": self.TOKEN, **answers})
        monkeypatch.setattr(pe.urllib.request, "urlopen", fake)
        return pe.Dropbox("app-key", "refresh"), fake

    def test_upload_refreshes_once_and_overwrites(self, monkeypatch, tmp_path):
        box, fake = self._box(monkeypatch, {"/2/files/upload": (200, {"path_display": "/pr-1/a.mp4"})})
        clip = tmp_path / "a.mp4"
        clip.write_bytes(b"mp4")
        box.upload(clip, "/pr-1/a.mp4")
        box.upload(clip, "/pr-1/a.mp4")
        token, up1, _ = fake.requests
        assert b"grant_type=refresh_token" in token.data and b"client_id=app-key" in token.data
        assert up1.get_header("Authorization") == "Bearer short-lived"
        assert json.loads(up1.get_header("Dropbox-api-arg")) == {"path": "/pr-1/a.mp4", "mode": "overwrite", "mute": True}

    def test_an_existing_link_is_reused(self, monkeypatch):
        conflict = {"error_summary": "shared_link_already_exists/metadata/..",
                    "error": {".tag": "shared_link_already_exists",
                              "shared_link_already_exists": {"metadata": {"url": "https://dbx/old"}}}}
        box, fake = self._box(monkeypatch, {"/2/sharing/create_shared_link_with_settings": (409, conflict)})
        assert box.share("/pr-1/a.mp4") == "https://dbx/old"
        assert not any("list_shared_links" in r.full_url for r in fake.requests)

    def test_an_existing_link_without_metadata_is_listed(self, monkeypatch):
        conflict = {"error_summary": "shared_link_already_exists/..", "error": {".tag": "shared_link_already_exists"}}
        box, _ = self._box(monkeypatch, {
            "/2/sharing/create_shared_link_with_settings": (409, conflict),
            "/2/sharing/list_shared_links": (200, {"links": [{"url": "https://dbx/listed"}]}),
        })
        assert box.share("/pr-1/a.mp4") == "https://dbx/listed"

    def test_other_errors_are_raised_with_the_endpoint(self, monkeypatch):
        box, _ = self._box(monkeypatch, {"/2/sharing/create_shared_link_with_settings": (401, {"error_summary": "expired"})})
        with pytest.raises(pe.EvidenceError, match="create_shared_link_with_settings.*401"):
            box.share("/x")

    def test_an_oversized_file_is_refused_before_any_request(self, monkeypatch, tmp_path):
        box, fake = self._box(monkeypatch, {})
        monkeypatch.setattr(pe, "DROPBOX_UPLOAD_LIMIT", 3)
        big = tmp_path / "big.mp4"
        big.write_bytes(b"four")
        with pytest.raises(pe.EvidenceError, match="150 MB"):
            box.upload(big, "/big.mp4")
        assert fake.requests == []


class TestPublish:
    @pytest.fixture(autouse=True)
    def _no_env(self, monkeypatch):
        for name in ("GITHUB_STEP_SUMMARY", "DROPBOX_APP_KEY", "DROPBOX_REFRESH_TOKEN"):
            monkeypatch.delenv(name, raising=False)

    def test_falls_back_to_the_artifact_when_dropbox_fails(self, monkeypatch, tmp_path, capsys):
        # Would catch: Dropbox being down failing a PR whose code is fine, or the
        # comment claiming Dropbox isn't configured when it failed.
        TestComment.clip(tmp_path, "a--one")
        monkeypatch.setattr(pe, "to_mp4", lambda src, dest: dest.write_bytes(b"m") and dest)
        monkeypatch.setattr(pe, "to_gif", lambda src, dest: dest.write_bytes(b"g") and dest)
        TestDropbox()._box(monkeypatch, {"/2/files/upload": (503, {"error_summary": "down"})})
        monkeypatch.setenv("DROPBOX_APP_KEY", "k")
        monkeypatch.setenv("DROPBOX_REFRESH_TOKEN", "r")
        rc = pe.main(["publish", "--videos", str(tmp_path), "--sha", "abcdef1234567", "--artifact-url", "https://art"])
        out = capsys.readouterr().out
        assert rc == 0
        assert "Dropbox upload failed" in out and "https://art" in out and "isn't configured" not in out

    def test_one_broken_clip_keeps_the_others(self, monkeypatch, tmp_path, capsys):
        # Would catch: a run killed mid-recording losing every clip's comment (DA-EV-05).
        TestComment.clip(tmp_path, "a--good")
        TestComment.clip(tmp_path, "b--truncated")

        def mp4(src, dest):
            if "truncated" in src.name:
                raise pe.EvidenceError("ffmpeg failed (1): moov atom not found")
            return dest.write_bytes(b"m") and dest

        monkeypatch.setattr(pe, "to_mp4", mp4)
        monkeypatch.setattr(pe, "to_gif", lambda src, dest: dest.write_bytes(b"g") and dest)
        assert pe.main(["publish", "--videos", str(tmp_path), "--sha", "abc1234"]) == 0
        out = capsys.readouterr().out
        assert "**a--good**" in out and "Couldn't convert this clip: ffmpeg failed" in out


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
    """The workflows call the script; these pin the calls that carry the rule."""

    @staticmethod
    def steps(name: str) -> dict:
        wf = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())
        (job,) = wf["jobs"].values()
        return {s.get("name", ""): s for s in job["steps"]}, wf, job

    def test_the_check_gets_the_changed_files_and_the_live_body(self):
        steps, wf, _ = self.steps("pr-evidence.yml")
        run = "\n".join(s.get("run", "") for s in steps.values())
        assert "pr_evidence.py check --body-file" in run and "--files-from" in run
        # Fetched at run time: a re-run checks today's body, and no env-size limit.
        assert ".body" in run and "PR_BODY" not in run
        assert "edited" in wf[True]["pull_request"]["types"]  # YAML 1.1 reads the `on` key as True

    def test_the_video_job_takes_specs_from_the_script_and_never_runs_on_edits(self):
        steps, wf, job = self.steps("pr-walkthrough.yml")
        run = "\n".join(s.get("run", "") for s in steps.values())
        # The folder and name rules live in the script only; the workflow mustn't pick specs itself.
        assert "pr_evidence.py specs --files-from" in run and "e2e/walkthrough" not in run
        assert "edited" not in wf[True]["pull_request"]["types"]
        assert job["permissions"] == {"contents": "read", "pull-requests": "write"}

    def test_the_video_job_records_the_prs_own_commit_and_keeps_no_token(self):
        steps, _, _ = self.steps("pr-walkthrough.yml")
        checkout = next(s for s in steps.values() if str(s.get("uses", "")).startswith("actions/checkout"))
        assert checkout["with"]["ref"] == "${{ github.event.pull_request.head.sha }}"
        assert checkout["with"]["persist-credentials"] is False

    def test_cancelled_runs_publish_nothing(self):
        steps, _, _ = self.steps("pr-walkthrough.yml")
        for name in ("Upload the videos", "Post the videos on the PR"):
            assert "!cancelled()" in steps[name]["if"] and "always()" not in steps[name]["if"]

    def test_playwright_reads_walkthroughs_from_the_scripts_folder(self):
        config = (ROOT / "resurrector" / "dashboard" / "app" / "playwright.config.ts").read_text()
        assert pe.WALKTHROUGH_DIR.startswith(pe.APP_DIR)
        assert f"testDir: './{pe.WALKTHROUGH_DIR[len(pe.APP_DIR):].rstrip('/')}'" in config
