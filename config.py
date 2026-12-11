"""MaiBot-MaiGO-Adapter 配置模型定义。"""

from __future__ import annotations

from typing import List

from maibot_sdk import Field, PluginConfigBase


class PluginSectionConfig(PluginConfigBase):
    """插件总开关与版本节。"""

    __ui_label__ = "插件"

    enabled: bool = Field(default=True, description="是否启用 MaiGO 跨端记忆适配器")
    config_version: str = Field(default="0.1.0", description="配置文件结构版本")


class MaiGOServerConfig(PluginConfigBase):
    """MaiGO 服务端连接配置。"""

    __ui_label__ = "MaiGO 服务"

    url: str = Field(
        default="http://127.0.0.1:8768",
        description="MaiGO HTTP 服务根地址；为空时停用远端同步，插件优雅降级",
    )
    token: str = Field(
        default="",
        description="与 MaiGO auth_token 一致的 Bearer 令牌；本机未设令牌时可留空",
        json_schema_extra={"input_type": "password", "label": "访问令牌"},
    )
    branch_id: str = Field(
        default="maibot",
        description="向 MaiGO 自报的分支标识（默认 maibot）",
    )
    poll_interval_ms: int = Field(
        default=30_000,
        ge=1_000,
        description="后台定时刷新慢层简报缓存与跨端在播状态的间隔（毫秒）",
    )
    request_timeout_ms: int = Field(
        default=5_000,
        ge=500,
        description="单次请求 MaiGO 接口的超时上限（毫秒）",
    )


class ScopeConfig(PluginConfigBase):
    """事件上报与视图注入作用域控制。"""

    __ui_label__ = "同期作用域"

    platform: str = Field(default="qq", description="QQ 适配器平台名称")
    group_ids: List[str] = Field(
        default_factory=list,
        description="与直播及跨端生活双向互通的白名单群号列表（按 group 档注入并上报发言）",
    )
    public_fallback_groups: bool = Field(
        default=True,
        description="非白名单群聊是否默认只读注入 public 级公开跨端背景（绝不上报该群发言、不泄露 group/private 记忆）",
    )
    sync_private: bool = Field(
        default=True,
        description="是否将私聊互动按 visibility=private 上报并在私聊窗口按 private 档注入",
    )


class InjectionConfig(PluginConfigBase):
    """规划与回复双阶段上下文注入开关。"""

    __ui_label__ = "上下文注入"

    inject_planner: bool = Field(default=True, description="是否在规划请求前注入慢层今日生活与快层动态上下文")
    inject_replyer: bool = Field(default=True, description="是否在生成回复前附加精简动态近况、约定与本轮预召回")
    include_actor_cards: bool = Field(default=True, description="是否按近期发言对象向规划器附加脱敏跨端熟人提示")
    include_topics: bool = Field(default=True, description="是否在群聊动态上下文中附上未聊过的鲜活话头")
    pre_recall_enabled: bool = Field(default=True, description="规划前是否对当前消息做短超时高置信度跨端预召回")
    pre_recall_timeout_ms: int = Field(
        default=1_800,
        ge=100,
        le=5_000,
        description="规划前置自动预召回的单次超时预算（毫秒，覆盖云端向量检索 RTT，超时静默放行不阻塞主链）",
    )
    replyer_max_chars: int = Field(
        default=600,
        ge=100,
        le=3_000,
        description="回复前置精简注入的动态近况最大字符数",
    )


class SpeechBufferConfig(PluginConfigBase):
    """出站发言会话窗口归并配置。"""

    __ui_label__ = "出站窗口归并"

    enabled: bool = Field(default=True, description="是否将同会话连续多轮回复按空闲窗口合并上报")
    flush_idle_ms: int = Field(default=90_000, ge=0, le=600_000, description="同会话停顿多久后刷出归并段（毫秒）")
    max_turns: int = Field(default=6, ge=1, le=30, description="单段最多聚合几轮回复后立即刷出")
    min_chars: int = Field(default=4, ge=1, le=50, description="过滤短水词与回执的最少有效字数")


class GoLiveNotifyConfig(PluginConfigBase):
    """跨端正式开播延迟确认喊人配置。"""

    __ui_label__ = "开播喊人"

    group_ids: List[str] = Field(
        default_factory=list,
        description="检测到正式场稳定开播后，唤醒 QQ 麦麦前去喊人的通知群号列表；留空则不自动喊人",
    )
    delay_ms: int = Field(
        default=300_000,
        ge=0,
        description="直播开启并连续维持健康心跳多久后才去群里喊人（毫秒，默认 5 分钟）",
    )
    prelive_confirm_ms: int = Field(
        default=5_000,
        ge=0,
        description=(
            "检测到直播端处于候场倒计时（prelive）时，确认稳定多久就立即喊人（毫秒）；"
            "此时观众还没入场，早喊才能把人叫来。正式开播仍走上面的稳定延迟"
        ),
    )
    stale_after_ms: int = Field(
        default=180_000,
        ge=5_000,
        description="心跳超过多久未更新视为断开或异常，此时不触发喊人（毫秒）",
    )
    room_url: str = Field(
        default="",
        description="覆盖拼装的直播间访问地址；留空时对 B 站房间号自动拼 https://live.bilibili.com/<房间号>",
    )


class RelayConfig(PluginConfigBase):
    """播中双向实时转达、完成回执与直播主动冒泡配置。"""

    __ui_label__ = "播中实时互通"

    enabled: bool = Field(default=True, description="是否启用播中向直播实时转达事项、接收完成回执与直播主动发群")
    allowed_group_ids: List[str] = Field(
        default_factory=list,
        description="允许实时向直播递活及接收直播主动冒泡的群号列表；留空时默认跟随 scope.group_ids（全部互通群）",
    )
    default_group_id: str = Field(
        default="",
        description="直播主动发群未指定目标群且存在多个允许群时使用的默认群号；留空且多群时拒绝盲发首群",
    )
    allow_private: bool = Field(
        default=True,
        description="是否允许私聊答应的事项实时递给直播（服务端会自动脱敏发起人身份，不向公开直播泄露隐私）",
    )
    idea_cooldown_ms: int = Field(
        default=120_000,
        ge=0,
        description="通过 relay_to_live(kind='idea') 向直播递群友轻量点子的冷却间隔（毫秒，默认 2 分钟，防刷屏）",
    )
    sse_enabled: bool = Field(
        default=True,
        description="是否建立 MaiGO SSE 长连接以秒级接收完成回执与直播主动发群（断线自动重连并由轮询兜底）",
    )


class BackfillConfig(PluginConfigBase):
    """首次连通或新增白名单群聊时的低速历史对话回填配置。"""

    __ui_label__ = "历史回填"

    enabled: bool = Field(default=True, description="首次连通 MaiGO 时是否在后台低速回填近期高信噪比本人回复")
    days: int = Field(default=30, ge=0, le=365, description="首次回填覆盖最近几天（0 表示不限天数）")
    min_chars: int = Field(default=6, ge=1, le=200, description="忽略过短水词回复的最少字符数")
    batch_size: int = Field(default=20, ge=1, le=100, description="每批上报事件条数")
    batch_interval_ms: int = Field(default=1_000, ge=0, le=60_000, description="批次间低速间隔（毫秒）")
    db_path: str = Field(default="", description="显式指定 MaiBot.db 路径；留空自动向上定位")


class ProactiveShareConfig(PluginConfigBase):
    """真人感主动搬运与择群分享配置（带待分享口袋、动态气氛守门与多道护栏）。"""

    __ui_label__ = "主动搬运与分享"

    enabled: bool = Field(default=True, description="是否接收跨端留言板中的精选分享并按真人气氛择群主动发声")
    allowed_group_ids: List[str] = Field(
        default_factory=list,
        description="允许主动分享链接的群号列表；留空时跟随 scope.group_ids（单条分享每次最多只发往其中 1 个群）",
    )
    stash_ttl_minutes: int = Field(
        default=300,
        ge=30,
        le=1_440,
        description="待分享口袋保质期（分钟，默认 300 即 5 小时）；超时仍未等到合适群氛围则自然忘掉不再硬发",
    )
    quiet_start_hour: int = Field(
        default=0,
        ge=0,
        le=23,
        description="深夜免打扰起始小时（本地时区，含该时刻；起止时刻完全相同表示不启用）",
    )
    quiet_start_minute: int = Field(
        default=0,
        ge=0,
        le=59,
        description="深夜免打扰起始分钟（与起始小时合起来是静默开始的时刻）",
    )
    quiet_end_hour: int = Field(
        default=8,
        ge=0,
        le=23,
        description="深夜免打扰结束小时（本地时区，不含该时刻）",
    )
    quiet_end_minute: int = Field(
        default=30,
        ge=0,
        le=59,
        description="深夜免打扰结束分钟；默认 0:00~8:30 表示 00:00 起静默、08:30 整点恢复",
    )
    cold_group_latest_hour: int = Field(
        default=23,
        ge=0,
        le=24,
        description="冷群暖场（群里没在聊相关话题、纯找机会冒泡）的最晚小时，本地时间到点后不再暖场；24 表示不限制",
    )
    timezone_offset_hours: int = Field(default=8, ge=-12, le=14, description="判定作息与日上限的本地时区偏移（小时）")
    group_cooldown_minutes: int = Field(
        default=180,
        ge=0,
        le=1_440,
        description="同一群两次主动搬运分享之间的最小冷却间隔（分钟，默认 3 小时）",
    )
    daily_limit: int = Field(
        default=1,
        ge=0,
        le=20,
        description="全局每日主动搬运分享上限（条）；设为 0 表示只收纳不主动发群",
    )
    topic_match_only_group_ids: List[str] = Field(
        default_factory=list,
        description="禁止冷场主动塞视频、仅允许在群友正聊高度相关话题时顺势接梗的群号列表（如开发群）",
    )
    hush_cooldown_minutes: int = Field(
        default=300,
        ge=0,
        le=1_440,
        description="当群友明确喊停/嫌吵时，对该群挂起主动分享与闲扯插嘴的静默冷却时长（分钟，默认 5 小时）",
    )
    min_delay_seconds: int = Field(
        default=45,
        ge=0,
        le=600,
        description="收到跨端分享后随机延迟下限（秒），避免刚发帖就秒转显得像爬虫",
    )
    max_delay_seconds: int = Field(
        default=150,
        ge=0,
        le=1_800,
        description="收到跨端分享后随机延迟上限（秒）",
    )
    busy_chat_window_seconds: int = Field(
        default=180,
        ge=0,
        le=1_800,
        description="群内刚有无关热聊时的暂缓窗口（秒，默认 3 分钟内若大家在聊别的事则暂缓不打断）",
    )
    self_busy_window_seconds: int = Field(
        default=120,
        ge=0,
        le=1_800,
        description="麦麦自身刚连续密集回复时的单线程避让窗口（秒，默认 2 分钟内连回多条则暂缓）",
    )
    cold_group_min_idle_minutes: int = Field(
        default=15,
        ge=0,
        le=720,
        description="冷群暖场所需的最小安静时长（分钟，默认 15 分钟）",
    )
    skip_when_live: bool = Field(
        default=True,
        description="检测到 MaiGO 存在健康在播场次时是否暂缓刷手机搬运分享（单线程心智门控）",
    )
    unanswered_lock_limit: int = Field(
        default=1,
        ge=1,
        le=5,
        description="同一群连续几次主动分享无人回应后锁定该群，直到群里有真人开口才解锁（防唱独角戏）",
    )
    group_profile_auto_enabled: bool = Field(
        default=True,
        description="是否低频从群聊中自动提炼高置信度活跃话题（宁缺毋滥，低置信度或疑似反串一律留空）",
    )


class ResearchConfig(PluginConfigBase):
    """群聊遇到未知实事、典故或热梗时现场联网核实并委托后台归档的配置。"""

    __ui_label__ = "后台静默查梗"

    enabled: bool = Field(default=True, description="是否允许麦麦调用 lookup_unknown_topic 核实并归档陌生实事或热梗")
    target_branch: str = Field(default="hermes_research", description="接收静默查证留言的 MaiGO 后台分身分支标识")
    cooldown_ms: int = Field(default=120_000, ge=0, description="两次后台留言派单之间的最小冷却间隔（毫秒）")
    dedup_window_ms: int = Field(default=21_600_000, ge=0, description="同一查询词在此窗口内不重复派单（毫秒，默认 6 小时）")
    live_search_enabled: bool = Field(
        default=True,
        description="调用 lookup_unknown_topic 时是否先通过同机 Hermes 搜索后端现场联网核实，再由后台沉淀见闻",
    )
    hermes_bin: str = Field(
        default="",
        description="显式指定 hermes 可执行文件路径；留空自动探测 PATH 与 /root/.local/bin/hermes",
    )
    subscriptions_config_path: str = Field(
        default="/root/.hermes/workspace/subscriptions.toml",
        description="proxy_url 留空时自动复用的 Hermes 订阅配置文件路径",
    )
    proxy_url: str = Field(
        default="",
        description="现场联网搜索使用的 HTTP(S) 代理地址；留空自动从 subscriptions.toml 读取",
    )
    live_search_timeout_ms: int = Field(
        default=12_000,
        ge=2_000,
        le=25_000,
        description="单次现场联网搜索超时上限（毫秒，须低于宿主 30 秒插件 RPC 上限）",
    )
    live_search_cooldown_ms: int = Field(
        default=8_000,
        ge=0,
        le=120_000,
        description="两次现场联网搜索之间的短冷却间隔（毫秒）",
    )
    jargon_bridge_enabled: bool = Field(
        default=True,
        description="是否在宿主黑话含义推断落库前联动 MaiGO 公开外界见闻校准释义，并对未收录高频词后台静默派查",
    )
    jargon_recall_timeout_ms: int = Field(
        default=1_500,
        ge=300,
        le=3_500,
        description="黑话钩子查询 MaiGO 外界见闻的短超时预算（毫秒，严格低于宿主 5 秒钩子上限）",
    )


class EmbodiedConfig(PluginConfigBase):
    """单核具身注意力、播中说话打字避让、群聊公共话题上推与现场 B 站检索配置。"""

    __ui_label__ = "单核具身与现场检索"

    enabled: bool = Field(default=True, description="是否开启直播期手脑占用节律调整与说话-打字避让")
    speaking_defer_min_ms: int = Field(
        default=1_800,
        ge=0,
        le=3_500,
        description="主播正开口说话时群聊发信避让延迟下限（毫秒，严格小于宿主 5s 钩子上限）",
    )
    speaking_defer_max_ms: int = Field(
        default=2_800,
        ge=0,
        le=3_500,
        description="主播正开口说话时群聊发信避让延迟上限（毫秒）",
    )
    group_to_live_topic_enabled: bool = Field(
        default=True,
        description="是否在播期间从白名单互通群提炼公共热议话题推入直播话题匣（严禁私聊与个人近况）",
    )
    group_topic_cooldown_minutes: int = Field(
        default=20,
        ge=1,
        le=120,
        description="同一白名单群向直播端上推公共话题的最小冷却间隔（分钟）",
    )
    bili_search_enabled: bool = Field(
        default=True,
        description="是否启用群聊联想现场搜索 B 站视频与高赞热评工具",
    )
    bili_bin: str = Field(
        default="",
        description="显式指定 bili 可执行文件路径；留空时自动探测 PATH 与常用用户目录",
    )
    bili_search_cooldown_ms: int = Field(
        default=15_000,
        ge=0,
        le=120_000,
        description="两次现场 B 站搜索之间的短冷却间隔（毫秒）",
    )
    emoji_cooldown_seconds: int = Field(
        default=600,
        ge=0,
        le=3_600,
        description="普通群聊未显式被 @ 时，附加表情包之间的冷却秒数（默认 10 分钟，避免小图库高频兜底哭惨图）",
    )
    max_recall_per_turn: int = Field(
        default=2,
        ge=1,
        le=8,
        description="单次响应轮次中允许调用 recall_life 的最大次数，超出立即短路提示按已有印象简短回应",
    )


class LinkGuardConfig(PluginConfigBase):
    """出站链接守卫：只放行有出处的链接，并限制同群连续发链接。"""

    __ui_label__ = "出站链接守卫"

    enabled: bool = Field(default=True, description="是否拦截上下文里从未出现过的链接（防模型凭记忆编造网址）")
    known_ttl_minutes: int = Field(
        default=720,
        ge=10,
        le=10_080,
        description="一条链接从出现在群聊、见闻、联网查证结果里起，多久内允许被引用（分钟，默认 12 小时）",
    )
    group_link_cooldown_minutes: int = Field(
        default=20,
        ge=0,
        le=1_440,
        description="同一群两次带链接发言之间的最小间隔（分钟）；对方明确点名索要链接时不受限；0 表示不限制",
    )
    allowed_url_prefixes: List[str] = Field(
        default_factory=list,
        description="始终放行的链接前缀（如自己的直播间主页地址），不要求先在上下文里出现过",
    )


class MaiGOAdapterConfig(PluginConfigBase):
    """MaiBot-MaiGO-Adapter 顶层配置根。"""

    plugin: PluginSectionConfig = Field(default_factory=PluginSectionConfig)
    server: MaiGOServerConfig = Field(default_factory=MaiGOServerConfig)
    scope: ScopeConfig = Field(default_factory=ScopeConfig)
    injection: InjectionConfig = Field(default_factory=InjectionConfig)
    speech_buffer: SpeechBufferConfig = Field(default_factory=SpeechBufferConfig)
    go_live: GoLiveNotifyConfig = Field(default_factory=GoLiveNotifyConfig)
    relay: RelayConfig = Field(default_factory=RelayConfig)
    backfill: BackfillConfig = Field(default_factory=BackfillConfig)
    proactive_share: ProactiveShareConfig = Field(default_factory=ProactiveShareConfig)
    research: ResearchConfig = Field(default_factory=ResearchConfig)
    embodied: EmbodiedConfig = Field(default_factory=EmbodiedConfig)
    link_guard: LinkGuardConfig = Field(default_factory=LinkGuardConfig)
