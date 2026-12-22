"""
Crawler flow definition: a graph of typed nodes, edited visually in the frontend
and executed by app.flow.engine.

Items travel along edges. An item is {url, html, record}:
  start    -> emits one item per URL (url only)
  fetch    -> loads item.url, sets item.html
  paginate -> passes the page on, and re-queues the upstream fetch for the next page
  extract  -> turns a page into one record, or one record per `item_selector` match
  follow   -> turns a record (or page links) into new URLs to fetch; record is inherited
  save     -> sink: upserts records into a table
"""

from typing import Annotated, Dict, List, Literal, Optional, Union

from pydantic import BaseModel, Field, model_validator

from app.database.data_service import IDENTIFIER_PATTERN


class Position(BaseModel):
    x: float = 0
    y: float = 0


# ---------------------------------------------------------------- fetch actions


class BrowserAction(BaseModel):
    """Browser interaction run after page load (only for render=browser)."""

    type: Literal["click", "type", "scroll", "wait", "wait_for"]
    selector: Optional[str] = None
    value: Optional[str] = None  # text for "type"
    times: int = Field(1, ge=1, le=100)  # repeat count for click/scroll
    ms: int = Field(1000, ge=0, le=60000)  # pause after each action / for "wait"

    @model_validator(mode="after")
    def _needs_selector(self):
        if self.type in ("click", "type", "wait_for") and not self.selector:
            raise ValueError(f"action '{self.type}' requires a selector")
        return self


# ------------------------------------------------------------------ transforms


class Transform(BaseModel):
    type: Literal[
        "trim",
        "lower",
        "upper",
        "number",
        "regex",
        "replace",
        "absolute_url",
        "join",
        "first",
        "default",
    ]
    pattern: Optional[str] = None  # regex / replace
    replacement: str = ""  # replace
    group: int = 0  # regex
    separator: str = ", "  # join
    value: Optional[str] = None  # default


class FieldRule(BaseModel):
    name: str = Field(pattern=IDENTIFIER_PATTERN)
    kind: Literal["css", "xpath", "regex", "emails", "phones", "json"] = "css"
    # css/xpath: selector; regex: pattern applied to page text; emails/phones: unused;
    # json: path relative to the JSON item, e.g. "price.amount", "tags[*].name"
    selector: str = ""
    # None/"text" = text content, "html" = inner HTML, otherwise attribute name
    attr: Optional[str] = None
    multiple: bool = False
    required: bool = False  # drop the record if this field is empty
    transforms: List[Transform] = Field(default_factory=list)

    @model_validator(mode="after")
    def _needs_selector(self):
        if self.kind in ("css", "xpath", "regex", "json") and not self.selector:
            raise ValueError(f"field '{self.name}' ({self.kind}) requires a selector")
        return self


# ----------------------------------------------------------------- node configs


class StartConfig(BaseModel):
    urls: List[str] = Field(default_factory=list)
    url_pattern: Optional[str] = None  # e.g. "https://site/{id}"
    ids: List[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _has_input(self):
        if not self.urls and not (self.url_pattern and self.ids):
            raise ValueError("start needs `urls` or `url_pattern` + `ids`")
        if self.url_pattern and "{id}" not in self.url_pattern:
            raise ValueError("url_pattern must contain {id}")
        return self


class FetchConfig(BaseModel):
    # auto = static HTTP first, fall back to the browser if the page looks empty
    render: Literal["auto", "static", "browser"] = "auto"
    wait_for: Optional[str] = None  # selector to wait for (browser)
    wait_after_ms: int = Field(0, ge=0, le=60000)
    timeout_s: int = Field(60, ge=5, le=300)
    actions: List[BrowserAction] = Field(default_factory=list)
    respect_robots: bool = True
    use_proxy: bool = False
    # Browser only: capture JSON (XHR/fetch) responses whose URL contains this;
    # the page payload then becomes a JSON array of the captured bodies.
    capture_json_url_contains: Optional[str] = None


class PaginateConfig(BaseModel):
    mode: Literal["next_selector", "url_template"] = "next_selector"
    next_selector: Optional[str] = None  # link to the next page, e.g. "a.next"
    url_template: Optional[str] = None  # e.g. "https://site/list?page={page}"
    start_page: int = Field(2, ge=0)
    max_pages: int = Field(5, ge=1, le=10000)

    @model_validator(mode="after")
    def _mode_fields(self):
        if self.mode == "next_selector" and not self.next_selector:
            raise ValueError("paginate(next_selector) requires next_selector")
        if self.mode == "url_template" and (
            not self.url_template or "{page}" not in self.url_template
        ):
            raise ValueError("paginate(url_template) requires url_template with {page}")
        return self


class ExtractConfig(BaseModel):
    item_selector: Optional[str] = None  # one record per match; None = one per page
    item_path: Optional[str] = None  # same, for JSON payloads, e.g. "data.items[*]"
    fields: List[FieldRule] = Field(min_length=1)


class LlmField(BaseModel):
    name: str = Field(pattern=IDENTIFIER_PATTERN)
    description: str = ""


class LlmExtractConfig(BaseModel):
    """Let an LLM read the page text and return the requested fields as JSON."""

    instructions: str = ""
    fields: List[LlmField] = Field(min_length=1)
    multiple: bool = False  # True: page contains a list of records
    max_chars: int = Field(20000, ge=500, le=200000)  # page text sent to the model


class FollowConfig(BaseModel):
    # Either take the URL from a record field (after extract),
    # or collect links from the page with a selector (after fetch).
    url_field: Optional[str] = None
    link_selector: Optional[str] = None
    max_links: Optional[int] = Field(None, ge=1)

    @model_validator(mode="after")
    def _one_source(self):
        if bool(self.url_field) == bool(self.link_selector):
            raise ValueError("follow needs exactly one of url_field or link_selector")
        return self


class SaveConfig(BaseModel):
    table_name: str = Field(pattern=IDENTIFIER_PATTERN)
    unique_key: str = Field("source_url", pattern=IDENTIFIER_PATTERN)


# ------------------------------------------------------------------------ nodes


class _NodeBase(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    label: Optional[str] = None
    position: Position = Field(default_factory=Position)


class StartNode(_NodeBase):
    type: Literal["start"]
    config: StartConfig


class FetchNode(_NodeBase):
    type: Literal["fetch"]
    config: FetchConfig = Field(default_factory=FetchConfig)


class PaginateNode(_NodeBase):
    type: Literal["paginate"]
    config: PaginateConfig


class ExtractNode(_NodeBase):
    type: Literal["extract"]
    config: ExtractConfig


class LlmExtractNode(_NodeBase):
    type: Literal["llm_extract"]
    config: LlmExtractConfig


class FollowNode(_NodeBase):
    type: Literal["follow"]
    config: FollowConfig


class SaveNode(_NodeBase):
    type: Literal["save"]
    config: SaveConfig


FlowNode = Annotated[
    Union[
        StartNode, FetchNode, PaginateNode, ExtractNode, LlmExtractNode, FollowNode, SaveNode
    ],
    Field(discriminator="type"),
]

# Which node types may feed which (enforced on save, mirrored in the frontend)
ALLOWED_EDGES: Dict[str, set] = {
    "start": {"fetch"},
    "fetch": {"paginate", "extract", "llm_extract", "follow"},
    "paginate": {"extract", "llm_extract", "follow"},
    "extract": {"follow", "save"},
    "llm_extract": {"follow", "save"},
    "follow": {"fetch"},
    "save": set(),
}


class FlowEdge(BaseModel):
    id: Optional[str] = None
    source: str
    target: str


class CookieDef(BaseModel):
    name: str = Field(min_length=1)
    value: str  # may contain {{secret:NAME}}
    domain: str = Field(min_length=1)  # e.g. ".example.com"
    path: str = "/"


class SessionConfig(BaseModel):
    """
    Authenticated crawling. Before the run, optionally open `login_url` in a
    browser and perform `actions` (fill username/password, click submit); the
    resulting cookies plus `cookies`/`headers` are applied to every fetch.
    Values may reference secrets as {{secret:NAME}} (env FLOW_SECRET_NAME),
    so credentials are never stored in the flow definition.
    """

    login_url: Optional[str] = None
    actions: List[BrowserAction] = Field(default_factory=list)
    success_selector: Optional[str] = None  # must appear after login, else fail fast
    cookies: List[CookieDef] = Field(default_factory=list)
    headers: Dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _login_needs_url(self):
        if (self.actions or self.success_selector) and not self.login_url:
            raise ValueError("session actions/success_selector require login_url")
        return self


class NotifyConfig(BaseModel):
    webhook_url: str = Field(pattern=r"^https?://")
    on: List[Literal["failed", "completed", "no_records"]] = Field(
        default_factory=lambda: ["failed", "no_records"]
    )


class FlowSettings(BaseModel):
    max_concurrent: int = Field(5, ge=1, le=50)
    max_items: Optional[int] = Field(None, ge=1)  # stop after N saved records
    delay_ms: int = Field(0, ge=0, le=60000)  # extra delay between fetches
    session: Optional[SessionConfig] = None
    notify: Optional[NotifyConfig] = None


class FlowDefinition(BaseModel):
    nodes: List[FlowNode] = Field(min_length=1)
    edges: List[FlowEdge] = Field(default_factory=list)
    settings: FlowSettings = Field(default_factory=FlowSettings)

    @model_validator(mode="after")
    def _validate_graph(self):
        ids = [n.id for n in self.nodes]
        if len(ids) != len(set(ids)):
            raise ValueError("node ids must be unique")
        by_id = {n.id: n for n in self.nodes}

        starts = [n for n in self.nodes if n.type == "start"]
        if len(starts) != 1:
            raise ValueError("flow needs exactly one start node")

        for e in self.edges:
            if e.source not in by_id or e.target not in by_id:
                raise ValueError(f"edge {e.source}->{e.target} references unknown node")
            src, dst = by_id[e.source].type, by_id[e.target].type
            if dst not in ALLOWED_EDGES[src]:
                raise ValueError(f"{src} node cannot connect to {dst} node")

        # Pagination loops are handled inside the engine, so the graph must be a DAG
        children: Dict[str, List[str]] = {i: [] for i in ids}
        for e in self.edges:
            children[e.source].append(e.target)
        state: Dict[str, int] = {}

        def visit(node_id: str):
            state[node_id] = 1
            for c in children[node_id]:
                if state.get(c) == 1:
                    raise ValueError("flow graph must not contain cycles")
                if c not in state:
                    visit(c)
            state[node_id] = 2

        visit(starts[0].id)
        return self

    def children_of(self, node_id: str) -> List[str]:
        return [e.target for e in self.edges if e.source == node_id]

    def node(self, node_id: str):
        return next(n for n in self.nodes if n.id == node_id)


class FlowUpsert(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    description: Optional[str] = None
    definition: FlowDefinition
    schedule: Optional[str] = None  # 5-field cron, evaluated in SCHEDULE_TIMEZONE
    schedule_enabled: bool = False

    @model_validator(mode="after")
    def _valid_cron(self):
        if self.schedule is not None:
            self.schedule = self.schedule.strip() or None
        if self.schedule:
            validate_cron(self.schedule)
        if self.schedule_enabled and not self.schedule:
            raise ValueError("schedule_enabled requires a cron schedule")
        return self


_CRON_RANGES = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)]
_CRON_NAMES = [
    {},
    {},
    {},
    {m: i + 1 for i, m in enumerate(
        "jan feb mar apr may jun jul aug sep oct nov dec".split())},
    {d: i for i, d in enumerate("sun mon tue wed thu fri sat".split())},
]


def _cron_value(token: str, idx: int) -> int:
    token = token.lower()
    if token in _CRON_NAMES[idx]:
        return _CRON_NAMES[idx][token]
    if not token.isdigit():
        raise ValueError(f"{token!r} is not a number")
    value = int(token)
    lo, hi = _CRON_RANGES[idx]
    if not lo <= value <= hi:
        raise ValueError(f"{value} out of range {lo}-{hi}")
    return value


def validate_cron(expr: str) -> None:
    """Strict 5-field cron check (pycron silently accepts garbage)."""
    fields = expr.split()
    if len(fields) != 5:
        raise ValueError("schedule must be a 5-field cron expression, e.g. '0 2 * * *'")
    try:
        for idx, field in enumerate(fields):
            for part in field.split(","):
                base, _, step = part.partition("/")
                if step and (not step.isdigit() or int(step) == 0):
                    raise ValueError(f"bad step {step!r}")
                if base == "*":
                    continue
                start, _, end = base.partition("-")
                lo = _cron_value(start, idx)
                if end and _cron_value(end, idx) < lo:
                    raise ValueError(f"bad range {base!r}")
    except ValueError as e:
        raise ValueError(f"invalid cron expression {expr!r}: {e}") from None


class PreviewLimits(BaseModel):
    max_start_urls: int = Field(1, ge=1, le=10)
    max_pages: int = Field(1, ge=1, le=5)
    max_follow: int = Field(3, ge=1, le=20)
    max_records: int = Field(20, ge=1, le=200)


class PreviewRequest(BaseModel):
    definition: FlowDefinition
    limits: PreviewLimits = Field(default_factory=PreviewLimits)


class RenderRequest(BaseModel):
    url: str
    render: Literal["static", "browser"] = "browser"
    wait_after_ms: int = Field(1000, ge=0, le=30000)
    actions: List[BrowserAction] = Field(default_factory=list)
