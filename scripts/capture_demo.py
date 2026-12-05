"""Record docs/demo.gif: the /demo page loading, a question being typed, and the answer.

No LLM call is made. The browser's POST /ask is intercepted and fulfilled with a recorded
agent answer from the eval run (results/agent_eval_questions.jsonl): its answer text, SQL,
model, latency and token counts. The eval log does not keep result rows, so the recorded SQL
is replayed read-only (SQL guard + the agent's own read-only executor) against the live
warehouse to get the real rows. The page also carries a visible "replayed" badge.

Needs the stack up (`make up`) with January 2024 loaded, and Playwright + Pillow (not project deps):

    uv run --with playwright --with pillow playwright install chromium   # once
    uv run --with playwright --with pillow python scripts/capture_demo.py

Headless Chromium only. Not run by `make check`.
"""

import asyncio
import io
import json
from datetime import date

import yaml
from PIL import Image
from playwright.async_api import Route, async_playwright

from fleet.agent.guard import check_sql
from fleet.agent.tools import execute, render_sql
from fleet.config import REPO_ROOT
from fleet.contracts import AgentAnswer, MetricRequest
from fleet.semantic import compile_request, load_model

BASE_URL = "http://localhost:8000"
OUT = REPO_ROOT / "docs" / "demo.gif"
RECORD = {"set": "free_form", "id": "q31", "model": "claude-sonnet-5-5", "mode": "semantic"}
# The metric request the agent sent for q31. The eval log keeps only the rendered SQL, so this is
# checked below: it must compile to exactly the recorded SQL, otherwise the script stops.
REQUEST = MetricRequest(metric="total_revenue", start=date(2024, 1, 1), end=date(2024, 1, 31), grain="week")
VIEWPORT = {"width": 1000, "height": 900}
BADGE = "Answer replayed from a recorded eval run (Sonnet 5.5, question q31) - no live LLM call"


def load_record() -> dict:
    with open(REPO_ROOT / "results" / "agent_eval_questions.jsonl") as f:
        for line in f:
            r = json.loads(line)
            if all(r[k] == v for k, v in RECORD.items()):
                if not r["passed"] or r["agent_error"]:
                    raise SystemExit(f"record {RECORD} did not pass in the eval; pick another")
                return r
    raise SystemExit(f"record {RECORD} not found")


def question_text(qid: str) -> str:
    qs = yaml.safe_load((REPO_ROOT / "eval" / "questions.yaml").read_text())
    return next(q["question"] for q in qs if q["id"] == qid)


def build_answer() -> AgentAnswer:
    rec = load_record()
    sql, params = compile_request(load_model(), REQUEST)
    if render_sql(sql, params) != rec["sql"]:
        raise SystemExit("REQUEST does not compile to the recorded SQL; fix REQUEST")
    columns, rows = execute(check_sql(rec["sql"]))  # read-only login, guard-checked
    return AgentAnswer(
        question=question_text(rec["id"]),
        answer=rec["answer"],
        request=REQUEST,
        sql=rec["sql"],
        columns=columns,
        rows=rows,
        model=rec["model"],
        input_tokens=rec["input_tokens"],
        output_tokens=rec["output_tokens"],
        latency_ms=rec["latency_ms"],
    )


async def capture(ans: AgentAnswer) -> list[tuple[Image.Image, int]]:
    frames: list[tuple[Image.Image, int]] = []
    body = ans.model_dump_json()

    async def fulfill_ask(route: Route) -> None:
        await asyncio.sleep(2.2)  # long enough to show the "Thinking..." status
        await route.fulfill(status=200, content_type="application/json", body=body)

    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        page = await browser.new_page(viewport=VIEWPORT, device_scale_factor=1)

        async def shot(ms: int) -> None:
            frames.append((Image.open(io.BytesIO(await page.screenshot())).convert("RGB"), ms))

        await page.route("**/ask", fulfill_ask)
        await page.goto(f"{BASE_URL}/demo", wait_until="networkidle")
        await page.evaluate(
            """(text) => {
              const b = document.createElement("div");
              b.textContent = text;
              b.style.cssText = "position:fixed;left:0;right:0;bottom:0;padding:7px 12px;font-size:13px;"
                + "text-align:center;background:#2a2a36;color:#e8e8ef;z-index:10";
              document.body.appendChild(b);
            }""",
            BADGE,
        )
        # Any value works: /ask never reaches the server. A wrong key would only get a 401 anyway.
        await page.fill("#key", "replay-no-llm")
        await shot(1500)

        await page.click("#q")
        for i, ch in enumerate(ans.question, 1):
            await page.keyboard.type(ch)
            if i % 4 == 0 or i == len(ans.question):
                await shot(70)
        frames[-1] = (frames[-1][0], 900)

        await page.keyboard.press("Enter")
        await page.wait_for_selector("#status:not(:empty)")
        await shot(900)
        await page.wait_for_timeout(1100)
        await shot(900)
        await page.wait_for_selector("#result:not([hidden])")
        await page.wait_for_timeout(200)
        await shot(2200)

        # Scroll down to the table and SQL, then hold on the bottom.
        bottom = await page.evaluate("document.documentElement.scrollHeight - innerHeight")
        steps = 10
        for s in range(1, steps + 1):
            await page.evaluate(f"window.scrollTo(0, {bottom * s // steps})")
            await shot(90)
        frames[-1] = (frames[-1][0], 3500)
        await browser.close()
    return frames


def write_gif(frames: list[tuple[Image.Image, int]]) -> None:
    images = [im.quantize(colors=128, method=Image.Quantize.MEDIANCUT) for im, _ in frames]
    images[0].save(
        OUT,
        save_all=True,
        append_images=images[1:],
        duration=[ms for _, ms in frames],
        loop=0,
        optimize=True,
        disposal=1,
    )


def main() -> None:
    ans = build_answer()
    print(f"replaying {RECORD}: {len(ans.rows)} rows from the warehouse")
    frames = asyncio.run(capture(ans))
    write_gif(frames)
    print(f"wrote {OUT.relative_to(REPO_ROOT)}: {len(frames)} frames, {OUT.stat().st_size / 1e6:.2f} MB")


if __name__ == "__main__":
    main()
