"""``/docs`` and ``/redoc``, for the dashboard and the bridge.

Swagger UI and ReDoc come from a CDN, as on FastAPI's own pages. On a robot
or a lab network without internet those stay blank: at once when the CDN is
refused, for over a minute when it doesn't answer. So here nothing waits for
the CDN, and until its script is there the page lists the endpoints from this
server's own ``/openapi.json``.
"""

from __future__ import annotations

import html

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

_PAGE = """<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>%(title)s</title>
<style>body{margin:0}</style>
%(style)s
</head>
<body>
%(body)s
<div id="offline" style="display:none;font:14px/1.5 system-ui,sans-serif;max-width:860px;margin:32px auto;padding:0 16px">
<h1 style="font-size:20px">API endpoints</h1>
<p>This page needs the internet for its interactive version, and it couldn't be reached.
The full description is in <a href="/openapi.json">/openapi.json</a>.</p>
<dl></dl></div>
<script>
const box = document.getElementById('offline');
let there = false, listed = false;
function ready() {
  there = true;
  box.style.display = 'none';
  %(start)s
}
async function list() {
  if (there || listed) return;
  listed = true;
  box.style.display = 'block';
  const paths = (await (await fetch('/openapi.json')).json()).paths;
  for (const [path, methods] of Object.entries(paths)) {
    for (const [method, info] of Object.entries(methods)) {
      const dt = document.createElement('dt'), dd = document.createElement('dd');
      dt.style.fontFamily = 'monospace';
      const args = (info.parameters || []).filter(p => p.in === 'query').map(p => p.name);
      dt.textContent = method.toUpperCase() + ' ' + path + (args.length ? '?' + args.join('=&') + '=' : '');
      dd.textContent = (info.description || info.summary || '').split('\\n\\n')[0];
      box.querySelector('dl').append(dt, dd);
    }
  }
}
setTimeout(list, 3000);
</script>
<script async src="%(script)s" onload="ready()" onerror="list()"></script>
</body>
</html>
"""

_SWAGGER = {
    # A style sheet that is still loading holds back the scripts after it, unless it is for another medium.
    "style": """<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"
 media="print" onload="this.media='all'">""",
    "body": '<div id="swagger-ui"></div>',
    "script": "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js",
    "start": """SwaggerUIBundle({
    url: '/openapi.json', dom_id: '#swagger-ui', layout: 'BaseLayout', deepLinking: true,
    showExtensions: true, showCommonExtensions: true,
    presets: [SwaggerUIBundle.presets.apis, SwaggerUIBundle.SwaggerUIStandalonePreset],
  });""",
}
_REDOC = {
    "style": "",
    "body": '<redoc spec-url="/openapi.json"></redoc>',
    "script": "https://cdn.jsdelivr.net/npm/redoc@2/bundles/redoc.standalone.js",
    "start": "",  # it starts itself
}


def add_docs(app: FastAPI) -> None:
    """Serve both pages on ``app``, created with ``docs_url=None, redoc_url=None``."""

    @app.get("/docs", include_in_schema=False)
    async def docs() -> HTMLResponse:
        return HTMLResponse(_PAGE % {"title": html.escape(app.title), **_SWAGGER})

    @app.get("/redoc", include_in_schema=False)
    async def redoc() -> HTMLResponse:
        return HTMLResponse(_PAGE % {"title": html.escape(app.title), **_REDOC})
