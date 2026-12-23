"""``/docs`` and ``/redoc``, for the dashboard and the bridge.

FastAPI's own pages load Swagger UI and ReDoc from a CDN. On a robot or a lab
network without internet that left a blank page. These are the same pages,
and when the scripts can't load they list the endpoints from this server's
own ``/openapi.json`` instead.
"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from fastapi.responses import HTMLResponse

_OFFLINE = """
<div id="offline" style="display:none;font:14px/1.5 system-ui,sans-serif;max-width:860px;margin:32px auto;padding:0 16px">
<h1 style="font-size:20px">API endpoints</h1>
<p>This page needs the internet for its interactive version, and it couldn't be reached.
The full description is in <a href="/openapi.json">/openapi.json</a>.</p>
<dl></dl></div>
<script>
addEventListener('load', async () => {
  if (window.SwaggerUIBundle || window.Redoc) return;
  const box = document.getElementById('offline');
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
});
</script>
"""


def add_docs(app: FastAPI) -> None:
    """Serve both pages on ``app``, created with ``docs_url=None, redoc_url=None``."""

    @app.get("/docs", include_in_schema=False)
    async def docs() -> HTMLResponse:
        return _page(get_swagger_ui_html(openapi_url="/openapi.json", title=app.title))

    @app.get("/redoc", include_in_schema=False)
    async def redoc() -> HTMLResponse:
        return _page(get_redoc_html(openapi_url="/openapi.json", title=app.title))


def _page(page: HTMLResponse) -> HTMLResponse:
    html = page.body.decode()
    return HTMLResponse(html.replace("</body>", _OFFLINE + "</body>"))
