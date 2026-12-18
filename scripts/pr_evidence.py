#!/usr/bin/env python3
"""PR evidence: the repo's PR rule, walkthrough video publishing, Dropbox sign-in.

The rule (.github/pull_request_template.md has the sections to fill in):

- Every PR body has an ``## Evidence`` and a ``## Devil's advocate`` section
  with something in them beyond the template's comments.
- A PR that changes the dashboard's source also adds or changes a walkthrough
  spec in ``resurrector/dashboard/app/e2e/walkthrough/``, or says why not with
  a line in its Evidence section: ``Walkthrough: none, because <reason>``.

CI (.github/workflows/pr-evidence.yml) checks the rule on every PR event,
including body edits, runs the PR's walkthrough specs with video on, and posts
the videos as one PR comment that each push updates. With Dropbox configured
(``dropbox-login``), the comment shows a GIF and links the full mp4; without
it, it links the run's artifact.

Standard library only: CI runs it before installing anything, and a local
pre-PR hook runs it with whatever python3 is on PATH.

Commands:
  check          the rule, on a PR body and its changed files
  check-command  the body half of the rule, on a ``gh pr create`` command line
  publish        webm to mp4 + GIF, upload to Dropbox if configured, post the comment
  dropbox-login  one-time sign-in; stores the refresh token as a repo secret through gh
"""
from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import json
import os
import re
import secrets
import shlex
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path

REQUIRED_SECTIONS = ("Evidence", "Devil's advocate")
UI_SOURCE = ("resurrector/dashboard/app/src/", "resurrector/dashboard/app/index.html")
WALKTHROUGH_DIR = "resurrector/dashboard/app/e2e/walkthrough/"
# One line: [ \t] rather than \s, so a bare "because" can't borrow the next line as its reason.
OPT_OUT = re.compile(r"^[ \t]*[-*]?[ \t]*walkthrough:[ \t]*none,?[ \t]+because[ \t]+\S.{4,}",
                     re.IGNORECASE | re.MULTILINE)
COMMENT_MARKER = "<!-- rr-walkthrough-evidence -->"
GH_PR_CREATE = re.compile(r"\bgh\s+pr\s+create\b")

# Dropbox caps a single upload request at 150 MB; walkthrough clips are a few MB.
DROPBOX_UPLOAD_LIMIT = 150 * 1024 * 1024
# A GIF bigger than this is dropped from the comment (the mp4 link stays):
# GitHub's image proxy won't fetch very large images.
GIF_MAX_BYTES = 8 * 1024 * 1024
GIF_STEPS = ((800, 6), (560, 4))

_COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
_HEADING = re.compile(r"^##[ \t]+(.+?)[ \t]*#*[ \t]*$", re.MULTILINE)


class EvidenceError(Exception):
    """A step failed in a way the user can act on; the message says how."""


# ---------------------------------------------------------------- the rule

def _norm(heading: str) -> str:
    return heading.strip().replace("’", "'").casefold()


def sections(body: str) -> dict[str, str]:
    """``## Heading`` -> its text, with HTML comments removed. Keys are casefolded."""
    text = _COMMENT.sub("", body.replace("\r\n", "\n"))
    out: dict[str, str] = {}
    matches = list(_HEADING.finditer(text))
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        out.setdefault(_norm(m.group(1)), text[m.end():end].strip())
    return out


def check_body(body: str) -> list[str]:
    """Problems with a PR body: a required section missing or left as the template."""
    found = sections(body or "")
    problems = []
    for name in REQUIRED_SECTIONS:
        key = _norm(name)
        if key not in found:
            problems.append(f'The PR body has no "## {name}" section.')
        elif not found[key]:
            problems.append(f'The "## {name}" section is empty (the template\'s comments don\'t count).')
    return problems


def is_ui_source(path: str) -> bool:
    return any(path == p or path.startswith(p) for p in UI_SOURCE)


def is_walkthrough_spec(path: str) -> bool:
    return path.startswith(WALKTHROUGH_DIR) and path.endswith(".spec.ts")


def check_pr(body: str, files: list[str]) -> list[str]:
    """The whole rule: the body's sections, plus a walkthrough when the dashboard changed."""
    problems = check_body(body)
    ui = [f for f in files if is_ui_source(f)]
    if ui and not any(is_walkthrough_spec(f) for f in files):
        evidence = sections(body or "").get(_norm("Evidence"), "")
        if not OPT_OUT.search(evidence):
            shown = ", ".join(ui[:3]) + (f" and {len(ui) - 3} more" if len(ui) > 3 else "")
            problems.append(
                f"This PR changes the dashboard ({shown}) but no walkthrough spec in "
                f"{WALKTHROUGH_DIR}. Add one (CI records it and posts the video), or put "
                '"Walkthrough: none, because <reason>" in the Evidence section.'
            )
    return problems


def body_from_command(command: str, cwd: str | None = None) -> str | None:
    """The PR body a ``gh pr create`` command line would send, or None when it isn't one.

    ``--body-file``/``-F`` with a readable file gives that file. Otherwise the
    whole command line stands in for the body: it holds ``--body "..."`` and
    heredoc bodies verbatim, and with ``--fill`` it holds no sections at all.
    """
    if not GH_PR_CREATE.search(command):
        return None
    try:
        words = shlex.split(command, posix=True)
    except ValueError:
        words = command.split()
    for i, word in enumerate(words):
        path = None
        if word in ("--body-file", "-F") and i + 1 < len(words):
            path = words[i + 1]
        elif word.startswith("--body-file="):
            path = word.split("=", 1)[1]
        if path and path != "-":
            p = Path(path) if os.path.isabs(path) else Path(cwd or ".") / path
            try:
                return p.read_text(encoding="utf-8")
            except OSError:
                return command
    return command


# ------------------------------------------------------- video conversion

def _ffmpeg() -> str:
    exe = shutil.which("ffmpeg")
    if not exe:
        raise EvidenceError("ffmpeg isn't on PATH. Install it (macOS: brew install ffmpeg; Ubuntu: apt-get install ffmpeg).")
    return exe


def _run(cmd: list[str]) -> None:
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        tail = "\n".join(proc.stderr.strip().splitlines()[-5:])
        raise EvidenceError(f"{Path(cmd[0]).name} failed ({proc.returncode}):\n{tail}")


def to_mp4(src: Path, dest: Path) -> Path:
    """H.264 + faststart, which browsers and Dropbox's player stream without a download."""
    _run([_ffmpeg(), "-y", "-loglevel", "error", "-i", str(src), "-c:v", "libx264", "-preset", "veryfast",
          "-crf", "28", "-pix_fmt", "yuv420p", "-movflags", "+faststart", "-an", str(dest)])
    return dest


def to_gif(src: Path, dest: Path, max_bytes: int = GIF_MAX_BYTES) -> Path | None:
    """A looping GIF preview, smaller steps until it fits ``max_bytes``; None if none does."""
    for width, fps in GIF_STEPS:
        graph = (f"fps={fps},scale={width}:-1:flags=lanczos,split[a][b];"
                 "[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer")
        _run([_ffmpeg(), "-y", "-loglevel", "error", "-i", str(src), "-vf", graph, "-loop", "0", str(dest)])
        if dest.stat().st_size <= max_bytes:
            return dest
    dest.unlink(missing_ok=True)
    return None


# ----------------------------------------------------------------- Dropbox

_TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
_AUTHORIZE_URL = "https://www.dropbox.com/oauth2/authorize"
_API = "https://api.dropboxapi.com/2"
_CONTENT = "https://content.dropboxapi.com/2"


def _http(url: str, data: bytes | None, headers: dict[str, str]) -> dict:
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")
        try:
            parsed = json.loads(detail)
        except ValueError:
            parsed = None
        err = EvidenceError(f"Dropbox refused {urllib.parse.urlsplit(url).path} ({e.code}): {detail[:300]}")
        err.status = e.code  # type: ignore[attr-defined]
        err.payload = parsed  # type: ignore[attr-defined]
        raise err from None
    except urllib.error.URLError as e:
        raise EvidenceError(f"Can't reach Dropbox ({url}): {e.reason}") from None
    return json.loads(raw) if raw else {}


def raw_url(shared: str) -> str:
    """A Dropbox share link that serves the file itself (``raw=1``), keeping ``rlkey``."""
    parts = urllib.parse.urlsplit(shared)
    query = [(k, v) for k, v in urllib.parse.parse_qsl(parts.query) if k not in ("dl", "raw")]
    query.append(("raw", "1"))
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


@dataclass
class Dropbox:
    """An app-folder Dropbox app: every path is under ``/Apps/<app>/`` on the user's side."""

    app_key: str
    refresh_token: str
    _access: str | None = None

    @classmethod
    def from_env(cls) -> Dropbox | None:
        key, token = os.environ.get("DROPBOX_APP_KEY"), os.environ.get("DROPBOX_REFRESH_TOKEN")
        return cls(key, token) if key and token else None

    def _token(self) -> str:
        if not self._access:
            form = urllib.parse.urlencode({"grant_type": "refresh_token", "refresh_token": self.refresh_token,
                                           "client_id": self.app_key}).encode()
            got = _http(_TOKEN_URL, form, {"Content-Type": "application/x-www-form-urlencoded"})
            self._access = got["access_token"]
        return self._access

    def _call(self, endpoint: str, args: dict) -> dict:
        return _http(f"{_API}/{endpoint}", json.dumps(args).encode(),
                     {"Authorization": f"Bearer {self._token()}", "Content-Type": "application/json"})

    def upload(self, local: Path, remote: str) -> dict:
        size = local.stat().st_size
        if size > DROPBOX_UPLOAD_LIMIT:
            raise EvidenceError(f"{local.name} is {size // 2**20} MB; one Dropbox upload takes at most 150 MB.")
        arg = json.dumps({"path": remote, "mode": "overwrite", "mute": True})
        return _http(f"{_CONTENT}/files/upload", local.read_bytes(),
                     {"Authorization": f"Bearer {self._token()}", "Content-Type": "application/octet-stream",
                      "Dropbox-API-Arg": arg})

    def share(self, remote: str) -> str:
        """A share link for ``remote``; reuses the link if the file already has one."""
        try:
            return self._call("sharing/create_shared_link_with_settings", {"path": remote})["url"]
        except EvidenceError as e:
            if getattr(e, "status", None) != 409 or "shared_link_already_exists" not in str(e):
                raise
            payload = getattr(e, "payload", None) or {}
        existing = (payload.get("error", {}).get("shared_link_already_exists", {})
                    .get("metadata", {}).get("url"))
        if existing:
            return existing
        links = self._call("sharing/list_shared_links", {"path": remote, "direct_only": True}).get("links", [])
        if not links:
            raise EvidenceError(f"Dropbox says {remote} has a share link but lists none.")
        return links[0]["url"]


# ------------------------------------------------------------------ publish

@dataclass
class Clip:
    stem: str
    spec: str
    title: str
    status: str
    webm: Path
    mp4_url: str | None = None
    gif_url: str | None = None


def collect(videos: Path, specs: list[str] | None) -> list[Clip]:
    """The clips the walkthrough fixture saved, limited to ``specs`` when given."""
    clips = []
    for meta_path in sorted(videos.glob("*.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        webm = meta_path.with_suffix(".webm")
        if not webm.exists():
            continue
        spec = meta.get("spec", "")
        if specs and not (spec and any(s.endswith(spec) for s in specs)):
            continue
        clips.append(Clip(meta_path.stem, spec, meta.get("title", meta_path.stem), meta.get("status", "unknown"), webm))
    return clips


def render_comment(clips: list[Clip], sha: str, artifact_url: str | None, run_url: str | None,
                   dropbox: str, notes: list[str]) -> str:
    """The PR comment. ``dropbox`` is "used", "missing" (no secrets) or "failed"."""
    lines = [COMMENT_MARKER, f"### Walkthrough videos for {sha[:7]}", ""]
    if not clips:
        lines.append("No walkthrough video was recorded.")
    for c in clips:
        mark = "passed" if c.status == "passed" else f"**{c.status.upper()}**"
        lines.append(f"**{c.title}** (`{c.spec}`): {mark}")
        if c.gif_url:
            lines.append(f"![{c.title}]({c.gif_url})")
        if c.mp4_url:
            lines.append(f"[Full video (mp4)]({c.mp4_url})")
        lines.append("")
    where = f"[run artifact]({artifact_url})" if artifact_url else (f"[run]({run_url})" if run_url else "run artifact")
    if dropbox == "used":
        lines.append(f"Raw webm files are in the {where}.")
    elif dropbox == "missing":
        lines.append(f"Dropbox isn't configured for this repo, so the videos are in the {where} (webm, GitHub sign-in needed).")
    else:
        lines.append(f"The videos are in the {where} (webm, GitHub sign-in needed).")
    lines.extend(f"Note: {n}" for n in notes)
    return "\n".join(lines).rstrip() + "\n"


def _gh(args: list[str], payload: dict | None = None) -> str:
    proc = subprocess.run(["gh", *args], input=json.dumps(payload) if payload is not None else None,
                          capture_output=True, text=True)
    if proc.returncode != 0:
        raise EvidenceError(f"gh {' '.join(args[:3])} failed: {proc.stderr.strip()[:300]}")
    return proc.stdout


def post_comment(repo: str, pr: int, body: str) -> str:
    """Create the evidence comment, or update it in place if a run already posted one."""
    listing = _gh(["api", f"repos/{repo}/issues/{pr}/comments", "--paginate",
                   "--jq", f'.[] | select(.body | startswith("{COMMENT_MARKER}")) | .id'])
    ids = [line for line in listing.split() if line.strip()]
    if ids:
        _gh(["api", "-X", "PATCH", f"repos/{repo}/issues/comments/{ids[0]}", "--input", "-"], {"body": body})
        return "updated"
    _gh(["api", "-X", "POST", f"repos/{repo}/issues/{pr}/comments", "--input", "-"], {"body": body})
    return "posted"


def publish(args: argparse.Namespace) -> int:
    videos = Path(args.videos)
    specs = [s.strip() for s in Path(args.specs_from).read_text().splitlines() if s.strip()] if args.specs_from else None
    clips = collect(videos, specs) if videos.is_dir() else []
    box = Dropbox.from_env()
    dropbox_state = "used" if box else "missing"
    notes: list[str] = []
    out = videos / "converted"
    out.mkdir(parents=True, exist_ok=True)
    for c in clips:
        mp4 = to_mp4(c.webm, out / f"{c.stem}.mp4")
        gif = to_gif(c.webm, out / f"{c.stem}.gif")
        if gif is None:
            notes.append(f"{c.title}: the GIF preview was over {GIF_MAX_BYTES // 2**20} MB, so only the mp4 is linked.")
        if box:
            base = f"/pr-{args.pr}/{args.sha[:12]}"
            try:
                box.upload(mp4, f"{base}/{mp4.name}")
                c.mp4_url = box.share(f"{base}/{mp4.name}")
                if gif:
                    box.upload(gif, f"{base}/{gif.name}")
                    c.gif_url = raw_url(box.share(f"{base}/{gif.name}"))
            except EvidenceError as e:
                # Dropbox being down or the token revoked isn't the PR's fault:
                # fall back to the artifact link and say why.
                notes.append(f"Dropbox upload failed, so the videos are only in the run artifact: {e}")
                box, dropbox_state = None, "failed"
                for done in clips:
                    done.mp4_url = done.gif_url = None
    body = render_comment(clips, args.sha, args.artifact_url, args.run_url, dropbox_state, notes)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(body.replace(COMMENT_MARKER, "") + "\n")
    if args.repo and args.pr:
        try:
            print(f"Evidence comment {post_comment(args.repo, args.pr, body)} on #{args.pr}.")
        except EvidenceError as e:
            # Fork PRs get a read-only token; the job summary still has the comment.
            print(f"Couldn't comment on the PR ({e}). The comment is in the job summary.", file=sys.stderr)
    else:
        print(body)
    return 0


# ----------------------------------------------------------- dropbox-login

def _pkce() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)[:128]
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return verifier, challenge


def dropbox_login(args: argparse.Namespace) -> int:
    """PKCE sign-in, so the app secret never leaves dropbox.com; the token goes straight to gh."""
    verifier, challenge = _pkce()
    url = _AUTHORIZE_URL + "?" + urllib.parse.urlencode({
        "client_id": args.app_key, "response_type": "code", "token_access_type": "offline",
        "code_challenge": challenge, "code_challenge_method": "S256"})
    print("1. Open this link, sign in to Dropbox and allow the app:\n\n   " + url + "\n")
    code = getpass.getpass("2. Paste the code Dropbox shows (input is hidden): ").strip()
    if not code:
        raise EvidenceError("No code pasted; nothing was saved.")
    got = _http(_TOKEN_URL, urllib.parse.urlencode({
        "code": code, "grant_type": "authorization_code", "code_verifier": verifier,
        "client_id": args.app_key}).encode(), {"Content-Type": "application/x-www-form-urlencoded"})
    refresh = got.get("refresh_token")
    if not refresh:
        raise EvidenceError("Dropbox returned no refresh token; check the app allows offline access.")
    box = Dropbox(args.app_key, refresh, got.get("access_token"))
    probe = Path(os.environ.get("TMPDIR", "/tmp")) / "rr-evidence-check.txt"
    probe.write_text("rosbag-resurrector PR evidence: Dropbox sign-in check\n")
    try:
        meta = box.upload(probe, "/setup-check.txt")
        box.share("/setup-check.txt")
    finally:
        probe.unlink(missing_ok=True)
    print(f"3. Upload and share link work: the app wrote {meta.get('path_display', '/setup-check.txt')} "
          "inside its own app folder.")
    if args.no_secrets:
        print("--no-secrets: not storing anything. Run again without it to set the repo secrets.")
        return 0
    repo = ["--repo", args.repo] if args.repo else []
    for name, value in (("DROPBOX_APP_KEY", args.app_key), ("DROPBOX_REFRESH_TOKEN", refresh)):
        proc = subprocess.run(["gh", "secret", "set", name, *repo], input=value, capture_output=True, text=True)
        if proc.returncode != 0:
            raise EvidenceError(f"gh secret set {name} failed: {proc.stderr.strip()}")
    print("4. Set repo secrets DROPBOX_APP_KEY and DROPBOX_REFRESH_TOKEN. The token was never printed.")
    return 0


# --------------------------------------------------------------------- cli

def _read_files(path: str) -> list[str]:
    return [line.strip() for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pr_evidence.py", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("check", help="the rule, on a PR body and its changed files")
    p.add_argument("--body-file", required=True)
    p.add_argument("--files-from", help="changed file paths, one per line")

    p = sub.add_parser("check-command", help="the body half of the rule, on a gh pr create command line")
    p.add_argument("--hook", action="store_true",
                   help="read a Claude Code PreToolUse event on stdin; exit 2 with the reasons to block")

    p = sub.add_parser("publish", help="convert, upload and post the walkthrough videos")
    p.add_argument("--videos", required=True, help="the folder the walkthrough fixture saved clips to")
    p.add_argument("--specs-from", help="walkthrough spec paths this PR changed, one per line")
    p.add_argument("--sha", required=True)
    p.add_argument("--pr", type=int)
    p.add_argument("--repo")
    p.add_argument("--run-url")
    p.add_argument("--artifact-url")

    p = sub.add_parser("dropbox-login", help="one-time Dropbox sign-in; sets the repo secrets through gh")
    p.add_argument("--app-key", required=True, help="the app key from dropbox.com/developers")
    p.add_argument("--repo", help="owner/name; defaults to gh's current repo")
    p.add_argument("--no-secrets", action="store_true", help="check the sign-in only; store nothing")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "check":
            body = Path(args.body_file).read_text(encoding="utf-8")
            files = _read_files(args.files_from) if args.files_from else []
            problems = check_pr(body, files)
        elif args.cmd == "check-command":
            if args.hook:
                event = json.load(sys.stdin)
                command = (event.get("tool_input") or {}).get("command", "")
                body = body_from_command(command, event.get("cwd"))
            else:
                body = body_from_command(sys.stdin.read())
            if body is None:
                return 0  # not a gh pr create; the hook stays silent on every other command
            problems = check_body(body)
            if problems and args.hook:
                print("Blocked by the repo's PR rule (scripts/pr_evidence.py):\n- " + "\n- ".join(problems)
                      + "\nFill in .github/pull_request_template.md's sections, then create the PR again.",
                      file=sys.stderr)
                return 2
        elif args.cmd == "publish":
            return publish(args)
        else:
            return dropbox_login(args)
    except EvidenceError as e:
        print(f"pr_evidence: {e}", file=sys.stderr)
        return 1
    if problems:
        print("The PR doesn't meet the repo's PR rule:\n- " + "\n- ".join(problems), file=sys.stderr)
        return 1
    print("PR rule: OK.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
