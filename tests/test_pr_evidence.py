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

    def test_index_html_counts_as_dashboard_source(self):
        assert pe.check_pr(FILLED, ["resurrector/dashboard/app/index.html"]) != []

    def test_opt_out_with_a_reason_passes(self):
        body = _with_evidence("Walkthrough: none, because only a CSS variable was renamed.")
        assert pe.check_pr(body, [UI_FILE]) == []

    def test_opt_out_without_a_reason_fails(self):
        assert pe.check_pr(_with_evidence("Walkthrough: none, because"), [UI_FILE]) != []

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


class TestCommand:
    def test_other_commands_are_not_checked(self):
        assert pe.body_from_command("gh pr view 48") is None
        assert pe.body_from_command("git push && gh pr list") is None

    def test_heredoc_body_is_read_from_the_command_line(self):
        cmd = f'gh pr create --title "x" --body "$(cat <<\'EOF\'\n{FILLED}EOF\n)"'
        assert pe.check_body(pe.body_from_command(cmd)) == []

    def test_fill_has_no_sections(self):
        assert len(pe.check_body(pe.body_from_command("gh pr create --fill"))) == 2

    @pytest.mark.parametrize("flag", ["--body-file {p}", "-F {p}", "--body-file={p}"])
    def test_body_file_is_read_relative_to_the_hooks_cwd(self, tmp_path, flag):
        (tmp_path / "body.md").write_text(FILLED)
        body = pe.body_from_command("gh pr create -t x " + flag.format(p="body.md"), cwd=str(tmp_path))
        assert body == FILLED

    def test_unreadable_body_file_falls_back_to_the_command_line(self, tmp_path):
        body = pe.body_from_command("gh pr create -F missing.md", cwd=str(tmp_path))
        assert len(pe.check_body(body)) == 2

    def _hook(self, monkeypatch, capsys, command: str, cwd: str = "/") -> tuple[int, str, str]:
        event = {"tool_name": "Bash", "tool_input": {"command": command}, "cwd": cwd}
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(event)))
        rc = pe.main(["check-command", "--hook"])
        out, err = capsys.readouterr()
        return rc, out, err

    def test_hook_blocks_a_pr_without_the_sections(self, monkeypatch, capsys):
        rc, _, err = self._hook(monkeypatch, capsys, "gh pr create --fill")
        assert rc == 2 and "Evidence" in err and "pull_request_template.md" in err

    def test_hook_is_silent_on_other_commands(self, monkeypatch, capsys):
        # It runs on every Bash call; output there would be noise in every session.
        assert self._hook(monkeypatch, capsys, "ls -la") == (0, "", "")

    def test_hook_lets_a_filled_body_through(self, monkeypatch, capsys, tmp_path):
        (tmp_path / "b.md").write_text(FILLED)
        rc, _, _ = self._hook(monkeypatch, capsys, "gh pr create -F b.md", cwd=str(tmp_path))
        assert rc == 0


class TestComment:
    def test_raw_url_keeps_the_link_key(self):
        url = "https://www.dropbox.com/scl/fi/abc/clip.gif?rlkey=k1&dl=0"
        assert pe.raw_url(url) == "https://www.dropbox.com/scl/fi/abc/clip.gif?rlkey=k1&raw=1"

    def _clip(self, tmp_path, stem="a--b", status="passed", spec="e2e/walkthrough/a.spec.ts"):
        (tmp_path / f"{stem}.webm").write_bytes(b"webm")
        (tmp_path / f"{stem}.json").write_text(json.dumps({"spec": spec, "title": stem, "status": status}))

    def test_collect_keeps_only_the_prs_specs_and_skips_missing_videos(self, tmp_path):
        self._clip(tmp_path, "a--one", spec="e2e/walkthrough/a.spec.ts")
        self._clip(tmp_path, "b--two", spec="e2e/walkthrough/b.spec.ts")
        (tmp_path / "c--three.json").write_text(json.dumps({"spec": "e2e/walkthrough/c.spec.ts"}))
        clips = pe.collect(tmp_path, ["resurrector/dashboard/app/e2e/walkthrough/a.spec.ts",
                                      "resurrector/dashboard/app/e2e/walkthrough/c.spec.ts"])
        assert [c.stem for c in clips] == ["a--one"]

    def test_collect_ignores_a_clip_with_no_spec_when_filtering(self, tmp_path):
        self._clip(tmp_path, "x--y", spec="")
        assert pe.collect(tmp_path, ["resurrector/dashboard/app/e2e/walkthrough/a.spec.ts"]) == []

    def test_comment_marks_failures_and_shows_the_gif(self, tmp_path):
        ok = pe.Clip("a", "e2e/walkthrough/a.spec.ts", "opens a bag", "passed", tmp_path / "a.webm",
                     mp4_url="https://x/a.mp4", gif_url="https://x/a.gif?raw=1")
        bad = pe.Clip("b", "e2e/walkthrough/b.spec.ts", "plots", "timedOut", tmp_path / "b.webm")
        body = pe.render_comment([ok, bad], "0123456789abcdef", "https://art", None, "used", [])
        assert body.startswith(pe.COMMENT_MARKER)
        assert "0123456" in body and "**TIMEDOUT**" in body
        assert "![opens a bag](https://x/a.gif?raw=1)" in body and "[Full video (mp4)](https://x/a.mp4)" in body

    @pytest.mark.parametrize("state, phrase", [("missing", "isn't configured"), ("failed", "The videos are in")])
    def test_comment_says_why_the_videos_are_only_in_the_artifact(self, state, phrase):
        body = pe.render_comment([], "abc", "https://art", None, state, [])
        assert phrase in body and "https://art" in body
        if state == "failed":
            assert "isn't configured" not in body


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

    def test_publish_falls_back_to_the_artifact_when_dropbox_fails(self, monkeypatch, tmp_path, capsys):
        # Would catch: Dropbox being down failing a PR whose code is fine, or the
        # comment claiming Dropbox isn't configured when it failed.
        TestComment()._clip(tmp_path, "a--one")
        monkeypatch.setattr(pe, "to_mp4", lambda src, dest: dest.write_bytes(b"m") and dest)
        monkeypatch.setattr(pe, "to_gif", lambda src, dest: dest.write_bytes(b"g") and dest)
        self._box(monkeypatch, {"/2/files/upload": (503, {"error_summary": "down"})})
        monkeypatch.setenv("DROPBOX_APP_KEY", "k")
        monkeypatch.setenv("DROPBOX_REFRESH_TOKEN", "r")
        monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
        rc = pe.main(["publish", "--videos", str(tmp_path), "--sha", "abcdef1234567", "--artifact-url", "https://art"])
        out = capsys.readouterr().out
        assert rc == 0
        assert "Dropbox upload failed" in out and "https://art" in out and "isn't configured" not in out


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

    def test_a_gif_that_never_fits_is_dropped(self, clip, tmp_path):
        assert pe.to_gif(clip, tmp_path / "out.gif", max_bytes=10) is None
        assert not (tmp_path / "out.gif").exists()


def test_workflow_config_and_script_agree_on_the_walkthrough_folder():
    # Would catch: moving the folder in one place, so CI records nothing while
    # the check still demands a spec there.
    workflow = (ROOT / ".github" / "workflows" / "pr-evidence.yml").read_text()
    config = (ROOT / "resurrector" / "dashboard" / "app" / "playwright.config.ts").read_text()
    assert pe.WALKTHROUGH_DIR.replace("/", r"/") in workflow
    assert "testDir: './e2e/walkthrough'" in config
    assert pe.WALKTHROUGH_DIR == "resurrector/dashboard/app/e2e/walkthrough/"
