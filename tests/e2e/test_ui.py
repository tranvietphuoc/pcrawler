"""
Browser end-to-end tests for the PCrawler UI against a running stack.

Requires: `docker compose up -d` (UI on :8080), the test site container reachable
by the crawler as http://testsite:8000 (tests/e2e/testsite.py), and
FLOW_ALLOW_PRIVATE_URLS=true on api/worker. Tests run in file order and share state.

    .venv/bin/python -m pytest tests/e2e/test_ui.py -v
"""

import csv
import io
import re

import pytest
from openpyxl import load_workbook
from playwright.sync_api import Locator, Page, expect

TESTSITE_LIST = "http://testsite:8000/list?page=1"
TABLE = "e2e_ui_products"
PREFIX = "E2E UI"
FAKE_KEY = "sk-e2e-FAKE-123456789"
RUN_TIMEOUT_MS = 90_000

ALL_NODE_TITLES = [
    "Start", "Fetch", "Paginate", "Discover", "Follow", "Extract", "LLM Extract",
    "Filter", "Transform", "Dedupe", "Split", "Save", "Webhook",
]

state: dict = {}


# ------------------------------------------------------------------ helpers


def toast(page: Page, text: str) -> Locator:
    return page.locator(".toast-msg", has_text=text)


def inspector(page: Page) -> Locator:
    return page.locator("aside.inspector")


def flow_nodes(page: Page) -> Locator:
    return page.locator(".react-flow__node")


def node(page: Page, node_id: str) -> Locator:
    return page.locator(f'.react-flow__node[data-id="{node_id}"]')


def palette_item(page: Page, title: str) -> Locator:
    return page.locator(".palette-item").filter(
        has=page.locator(".palette-name", has_text=re.compile(f"^{re.escape(title)}$"))
    )


def field_input(scope: Locator, label: str) -> Locator:
    """Input of the form field whose label text is exactly `label`."""
    field = scope.locator(".field").filter(
        has=scope.page.locator(".field-label", has_text=re.compile(f"^{re.escape(label)}$"))
    )
    return field.locator("input, textarea, select").first


def select_node(page: Page, node_id: str) -> None:
    node(page, node_id).locator(".flow-node-head").click()
    expect(inspector(page).locator(".inspector-sub")).to_have_text(node_id)


def create_flow(page: Page, name: str, template: str | None = None) -> int:
    page.goto("/")
    page.get_by_role("button", name="Tạo flow").first.click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_label("Tên flow").fill(name)
    if template:
        card = dialog.locator(".template-card", has_text=template)
        expect(card).to_be_visible()
        card.click()
    dialog.get_by_role("button", name="Tạo và mở editor").click()
    page.wait_for_url(re.compile(r"/flows/\d+$"))
    expect(flow_nodes(page).first).to_be_visible()
    return int(page.url.rsplit("/", 1)[1])


def handle_center(page: Page, node_id: str, kind: str) -> tuple:
    box = node(page, node_id).locator(f".react-flow__handle.{kind}").bounding_box()
    assert box, f"{kind} handle of {node_id} not visible"
    return box["x"] + box["width"] / 2, box["y"] + box["height"] / 2


def drag_edge(page: Page, source: str, target: str) -> None:
    sx, sy = handle_center(page, source, "source")
    tx, ty = handle_center(page, target, "target")
    page.mouse.move(sx, sy)
    page.mouse.down()
    page.mouse.move((sx + tx) / 2, (sy + ty) / 2, steps=8)
    page.mouse.move(tx, ty, steps=8)
    page.mouse.up()


def node_ids(page: Page) -> list:
    return flow_nodes(page).evaluate_all("els => els.map(e => e.dataset.id)")


# --------------------------------------------------------- 1. shell + settings


def test_app_shell_theme_and_api_check(page: Page):
    page.goto("/")
    expect(page.locator(".topbar .brand")).to_have_text("PCrawler")
    for label in ("Flows", "Dữ liệu", "Cài đặt"):
        expect(page.locator(".topnav").get_by_role("link", name=label)).to_be_visible()

    html = page.locator("html")
    before = html.get_attribute("data-theme")
    page.locator(".topbar .icon-btn").click()
    after = "dark" if before == "light" else "light"
    expect(html).to_have_attribute("data-theme", after)
    page.locator(".topbar .icon-btn").click()
    expect(html).to_have_attribute("data-theme", before)

    page.goto("/settings")
    page.get_by_role("button", name="Lưu và kiểm tra").click()
    expect(toast(page, "kết nối OK")).to_be_visible()

    # Preview must cover both list pages for the working-flow test below
    page.get_by_label("Số trang mỗi phân trang").fill("2")
    page.get_by_role("button", name="Lưu", exact=True).click()
    expect(toast(page, "Đã lưu giới hạn Preview")).to_be_visible()


def test_llm_connection_key_never_displayed(page: Page):
    page.goto("/settings?tab=llm")
    expect(page.get_by_role("tab", name="Kết nối LLM")).to_have_attribute("aria-selected", "true")
    page.get_by_role("button", name="Thêm kết nối").first.click()
    dialog = page.get_by_role("dialog")
    expect(dialog).to_contain_text("không bao giờ hiển thị lại")
    options = dialog.get_by_label("Provider").locator("option").all_inner_texts()
    for label in ("OpenAI", "Anthropic (Claude)", "xAI (Grok)", "Ollama (local)", "Google Gemini"):
        assert label in options, options

    dialog.get_by_label("Tên kết nối").fill(f"{PREFIX} conn")
    dialog.locator("input.mono[autocomplete=off]").fill(FAKE_KEY)
    dialog.get_by_role("button", name="Lưu", exact=True).click()
    expect(dialog).to_be_hidden()

    row = page.locator("tr", has_text=f"{PREFIX} conn")
    expect(row).to_be_visible()
    expect(row).to_contain_text("…6789")
    assert "FAKE" not in page.content()

    # Edit dialog keeps the key hidden: empty input, hint only in the placeholder
    row.get_by_role("button", name="Sửa").click()
    key_input = page.get_by_role("dialog").locator("input.mono[autocomplete=off]")
    expect(key_input).to_have_value("")
    expect(key_input).to_have_attribute("placeholder", re.compile("Giữ key hiện tại"))
    assert "FAKE" not in page.content()
    page.get_by_role("dialog").get_by_role("button", name="Huỷ").click()

    row.get_by_role("button", name="Xoá").click()
    page.get_by_role("dialog").get_by_role("button", name=re.compile("^Xoá")).click()
    expect(row).to_have_count(0)


# ------------------------------------------------------- 2. editor mechanics


def test_editor_palette_all_nodes_edges_history(page: Page):
    flow_id = create_flow(page, f"{PREFIX} palette", template="books.toscrape")
    state["palette_flow"] = flow_id
    expect(flow_nodes(page)).to_have_count(8)  # books template
    expect(node(page, "extract_detail")).to_be_visible()

    # Drag-and-drop one node from the palette onto the canvas
    canvas = page.locator(".react-flow__pane")
    box = canvas.bounding_box()
    palette_item(page, "Filter").drag_to(canvas, target_position={"x": box["width"] - 250, "y": 120})
    expect(node(page, "filter_1")).to_be_visible()

    # Valid edge by dragging handles: extract -> filter
    edges = page.locator(".react-flow__edge")
    before_edges = edges.count()
    drag_edge(page, "extract_detail", "filter_1")
    expect(edges).to_have_count(before_edges + 1)

    # Invalid edge refused: start -> filter is not in ALLOWED_EDGES
    drag_edge(page, "start_1", "filter_1")
    page.keyboard.press("Escape")  # closes the "next node" menu if it opened
    expect(edges).to_have_count(before_edges + 1)

    # Click-to-add every other palette type
    page.locator(".react-flow__pane").click(position={"x": 30, "y": 30})  # deselect: no auto-connect
    for title in ALL_NODE_TITLES:
        if title == "Filter":
            continue
        count = flow_nodes(page).count()
        palette_item(page, title).click()
        expect(flow_nodes(page)).to_have_count(count + 1)
    expect(flow_nodes(page)).to_have_count(8 + 13)
    types = set(page.locator(".react-flow__node").evaluate_all(
        "els => els.map(e => [...e.classList].find(c => c.startsWith('react-flow__node-')).slice(17))"
    ))
    assert types >= {"start", "fetch", "paginate", "discover", "follow", "extract", "llm_extract",
                     "filter", "transform", "dedupe", "split", "save", "webhook_out"}, types

    # Undo / redo one addition. History groups changes until the graph settles
    # (useHistory SETTLE_MS = 350), so let the burst above settle first.
    settle_ms = 600
    page.wait_for_timeout(settle_ms)
    palette_item(page, "Transform").click()
    total = flow_nodes(page).count()
    page.wait_for_timeout(settle_ms)
    undo = page.get_by_role("button", name=re.compile("Hoàn tác"))
    redo = page.get_by_role("button", name=re.compile("Làm lại"))
    expect(undo).to_be_enabled()
    undo.click()
    expect(flow_nodes(page)).to_have_count(total - 1)
    expect(redo).to_be_enabled()
    redo.click()
    expect(flow_nodes(page)).to_have_count(total)

    # Auto-layout moves nodes
    target = node(page, "filter_1")
    before_tf = target.evaluate("e => e.style.transform")
    page.get_by_role("button", name="Sắp xếp").click()
    expect(target).not_to_have_attribute("style", re.compile(re.escape(before_tf)))

    # Rename by double-click
    node(page, "split_1").locator(".flow-node-titles").dblclick()
    rename = node(page, "split_1").locator("input.flow-node-rename")
    rename.fill("Tách màu")
    rename.press("Enter")
    expect(node(page, "split_1").locator(".flow-node-title")).to_have_text("Tách màu")

    # Delete key removes the selected node
    total = flow_nodes(page).count()
    node(page, "webhook_out_1").locator(".flow-node-summary").click()
    page.keyboard.press("Delete")
    expect(node(page, "webhook_out_1")).to_have_count(0)
    expect(flow_nodes(page)).to_have_count(total - 1)
    expect(page.locator(".save-state")).to_have_text("● Chưa lưu")


# ------------------------------------------------- 3. working flow end-to-end


def test_build_preview_save_run_export(page: Page, tmp_path):
    flow_id = create_flow(page, f"{PREFIX} products")
    state["work_flow"] = flow_id
    insp = inspector(page)

    select_node(page, "start_1")
    insp.get_by_label("URLs (mỗi dòng 1 URL)").fill(TESTSITE_LIST)

    select_node(page, "fetch_1")
    insp.get_by_role("radio", name="HTTP tĩnh", exact=True).click()
    expect(insp.get_by_role("radio", name="HTTP tĩnh", exact=True)).to_have_attribute("aria-checked", "true")
    expect(insp.get_by_label("Tuân thủ robots.txt")).to_be_checked()

    palette_item(page, "Paginate").click()  # auto-connects from the selected fetch node
    expect(insp.locator(".inspector-sub")).to_have_text("paginate_1")
    insp.get_by_label("Selector link trang sau").fill("a.next")

    palette_item(page, "Extract").click()
    expect(insp.locator(".inspector-sub")).to_have_text("extract_1")
    insp.get_by_label("Item selector (HTML)").fill(".item")
    cards = insp.locator(".item-card")
    first = cards.nth(0)
    first.get_by_label("Tên cột").fill("name")
    field_input(first, "Selector").fill("a.t")
    for name, selector in (("price", ".price"), ("colors", ".colors")):
        insp.get_by_role("button", name="Thêm field").click()
        card = cards.last
        card.get_by_label("Tên cột").fill(name)
        field_input(card, "Selector").fill(selector)
    price_card = cards.nth(1)
    price_card.get_by_role("button", name="Thêm transform").click()
    price_card.locator(".transform-row select").select_option(label="Thành số")
    expect(cards).to_have_count(3)

    palette_item(page, "Dedupe").click()
    expect(insp.locator(".inspector-sub")).to_have_text("dedupe_1")
    insp.locator("input.input.mono").first.fill("name")

    palette_item(page, "Save").click()
    expect(insp.locator(".inspector-sub")).to_have_text("save_1")
    insp.get_by_label("Tên bảng").fill(TABLE)
    insp.get_by_label("Khoá duy nhất (upsert)").fill("name")

    expect(page.locator(".react-flow__edge")).to_have_count(5)

    # Preview
    page.get_by_role("button", name="Preview", exact=True).click()
    table = page.locator(".bottom-body .data-table")
    expect(table).to_be_visible(timeout=60_000)
    names = table.locator("tbody tr").evaluate_all(
        "rows => rows.map(r => r.innerText)"
    )
    joined = "\n".join(names)
    for expected in ("Áo thun", "Quần jean", "Mũ"):
        assert expected in joined, joined
    expect(table.locator("tbody tr")).to_have_count(3)
    expect(node(page, "extract_1").locator(".flow-node-stats")).to_contain_text("ra 4")
    expect(node(page, "dedupe_1").locator(".flow-node-stats")).to_contain_text("ra 3")
    expect(table).to_contain_text("1234000")

    # Save (Ctrl+S), validate, run
    page.locator(".react-flow__pane").click(position={"x": 20, "y": 20})
    page.keyboard.press("Control+s")
    expect(page.locator(".save-state")).to_have_text("Đã lưu")
    page.get_by_role("button", name="Kiểm tra", exact=True).click()
    expect(toast(page, "Flow hợp lệ")).to_be_visible()
    page.get_by_role("button", name="Chạy", exact=True).click()
    expect(toast(page, "Đã đưa vào hàng đợi")).to_be_visible()

    run_row = page.locator(".runs-list tbody tr").first
    expect(run_row.locator(".badge")).to_have_text("Hoàn tất", timeout=RUN_TIMEOUT_MS)

    # Downloads for that run
    with page.expect_download() as dl:
        run_row.get_by_role("button", name=f"CSV {TABLE}").click()
    csv_path = tmp_path / "run.csv"
    dl.value.save_as(csv_path)
    raw = csv_path.read_bytes()
    assert raw.startswith("﻿".encode()), raw[:10]
    rows = list(csv.reader(io.StringIO(raw.decode("utf-8-sig"))))
    assert {"name", "price", "colors"} <= set(rows[0]), rows[0]
    assert len(rows) == 4, rows

    with page.expect_download() as dl:
        run_row.get_by_role("button", name=f"XLSX {TABLE}").click()
    xlsx_path = tmp_path / "run.xlsx"
    dl.value.save_as(xlsx_path)
    ws = load_workbook(xlsx_path).active
    header = [c.value for c in next(ws.iter_rows(max_row=1))]
    assert {"name", "price", "colors"} <= set(header), header
    assert ws.max_row == 4

    # Open the data for that run
    run_row.get_by_role("button", name=f"Xem {TABLE}").click()
    page.wait_for_url(re.compile(r"/data\?table="))
    expect(page.locator(".table-view")).to_contain_text("3 bản ghi trong lần chạy này")
    expect(page.locator(".table-area .data-table tbody tr")).to_have_count(3)


# --------------------------------------------- 4. validation error on a node


def test_validation_error_mapped_to_node(page: Page):
    page.goto(f"/flows/{state['work_flow']}")
    expect(node(page, "save_1")).to_be_visible()
    select_node(page, "save_1")
    inspector(page).get_by_label("Tên bảng").fill("bad name!")
    expect(inspector(page).locator(".field-error")).to_be_visible()  # client-side hint
    page.get_by_role("button", name="Kiểm tra", exact=True).click()
    expect(toast(page, "lỗi cấu hình")).to_be_visible()
    expect(node(page, "save_1").locator(".flow-node-error")).to_be_visible()
    expect(node(page, "save_1").locator(".flow-node")).to_have_class(re.compile("has-error"))
    expect(inspector(page).locator(".callout")).to_contain_text("pattern")
    for other in ("start_1", "extract_1"):
        expect(node(page, other).locator(".flow-node-error")).to_have_count(0)


# ------------------------------------------------------------- 5. data page


def test_data_page_search_and_controls(page: Page):
    page.goto("/data")
    page.locator(".data-table-item", has_text=TABLE).click()
    view = page.locator(".table-view")
    expect(view.locator("h2")).to_have_text(TABLE)
    expect(view).to_contain_text("3 bản ghi")
    view.get_by_placeholder("Tìm trong dữ liệu…").fill("jean")
    expect(view).to_contain_text("1 bản ghi")
    expect(view.locator(".table-area .data-table tbody tr")).to_have_count(1)
    expect(view.locator(".table-area")).to_contain_text("Quần jean")

    toggle = view.get_by_role("button", name=re.compile(r"^Cột \("))
    expect(toggle).to_be_visible()
    toggle.click()
    view.locator(".popover label", has_text="colors").locator("input").uncheck()
    expect(view.locator(".table-area thead")).not_to_contain_text("colors")
    expect(view.locator(".pager")).to_contain_text("1–1 / 1")
    expect(view.get_by_role("button", name="Trang sau")).to_be_disabled()


# --------------------------------------------------------------- 6. cleanup


def test_notify_email_form_sends_and_persists(page: Page):
    """Requires SMTP on the cluster pointing at Mailpit (tests/e2e/README.md)."""
    import json as _json
    import urllib.request

    def mailpit(path, method="GET"):
        req = urllib.request.Request(f"http://localhost:8025{path}", method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                body = r.read()
                return _json.loads(body) if method == "GET" else {}
        except OSError:
            return None

    if mailpit("/api/v1/messages") is None:
        pytest.skip("Mailpit not running on localhost:8025")
    mailpit("/api/v1/messages", "DELETE")

    flow_id = create_flow(page, "E2E UI notify")
    panel = inspector(page)
    panel.get_by_role("tab", name="Thông báo").click()
    panel.get_by_text("Gửi thông báo", exact=True).click()
    expect(panel.locator(".callout")).to_contain_text("Cần ít nhất một kênh")
    field_input(panel, "Email người nhận").fill("ops@test.local\nnot-an-email")
    expect(panel.locator(".callout")).to_contain_text("not-an-email")
    expect(panel.get_by_role("button", name="Gửi thử email")).to_be_disabled()
    field_input(panel, "Email người nhận").fill("ops@test.local")
    panel.get_by_role("button", name="Gửi thử email").click()
    expect(toast(page, "Đã gửi email")).to_be_visible()
    subjects = [m["Subject"] for m in mailpit("/api/v1/messages")["messages"]]
    assert "PCrawler: test notification" in subjects

    page.keyboard.press("Control+s")
    expect(toast(page, "Đã lưu")).to_be_visible()
    page.reload()
    inspector(page).get_by_role("tab", name="Thông báo").click()
    expect(field_input(inspector(page), "Email người nhận")).to_have_value("ops@test.local")
    assert flow_id > 0


def test_cleanup_created_flows(page: Page):
    page.goto("/")
    cards = page.locator(".flow-card", has_text=PREFIX)
    expect(cards.first).to_be_visible()
    while cards.count() > 0:
        n = cards.count()
        cards.first.get_by_role("button", name="Xoá").click()
        page.get_by_role("dialog").get_by_role("button", name="Xoá").click()
        expect(cards).to_have_count(n - 1)
