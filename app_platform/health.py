"""健康数据聚合、周报提示词、警报文案。纯函数，便于测试。"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta

METRIC_LABELS = {
    "hr_rest": "静息心率",
    "hr_max": "最高心率",
    "spo2_min": "血氧",
    "sleep_min": "睡眠",
    "steps": "步数",
    "sos": "SOS 求助",
    "fall": "跌倒",
    "no_data": "长时间无数据",
}

OP_LABELS = {"gt": "高于", "lt": "低于"}


def parse_date(value: str) -> date:
    return datetime.strptime(str(value), "%Y-%m-%d").date()


def monday_of(day: date) -> date:
    return day - timedelta(days=day.weekday())


def week_range(week_start: date) -> tuple[date, date]:
    return week_start, week_start + timedelta(days=6)


def _numbers(days: list[dict], key: str) -> list[float]:
    values = []
    for day in days:
        value = day.get(key)
        if isinstance(value, (int, float)):
            values.append(float(value))
    return values


def _avg(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 1) if values else None


def build_summary(days: list[dict]) -> dict:
    """把一周的日汇总压缩成给模型看的摘要（不喂原始数据）。"""
    ordered = sorted(days, key=lambda item: item.get("date") or "")
    sleep = _numbers(ordered, "sleep_min")
    deep = _numbers(ordered, "deep_min")
    hr_rest = _numbers(ordered, "hr_rest")
    hr_max = _numbers(ordered, "hr_max")
    spo2 = _numbers(ordered, "spo2_min")
    steps = _numbers(ordered, "steps")
    active = _numbers(ordered, "active_min")

    return {
        "week_start": ordered[0]["date"] if ordered else None,
        "week_end": ordered[-1]["date"] if ordered else None,
        "days": len(ordered),
        "sleep_avg_min": _avg(sleep),
        "sleep_min_min": int(min(sleep)) if sleep else None,
        "deep_avg_min": _avg(deep),
        "hr_rest_avg": _avg(hr_rest),
        "hr_rest_max": int(max(hr_rest)) if hr_rest else None,
        "hr_max": int(max(hr_max)) if hr_max else None,
        "spo2_min": int(min(spo2)) if spo2 else None,
        "steps_avg": int(sum(steps) / len(steps)) if steps else None,
        "steps_total": int(sum(steps)) if steps else None,
        "steps_days": len(steps),
        "active_days": sum(1 for value in active if value > 0),
        "workout_days": sum(1 for day in ordered if day.get("workout_min")),
    }


def report_prompt(
    summary: dict, display_name: str = "主人", audience: str = "private"
) -> str:
    # 不把逐日明细塞进提示词，避免模型写成“逐日健康播报”。
    compact = {
        key: value
        for key, value in summary.items()
        if key not in ("daily", "days")
    }
    data = json.dumps(compact, ensure_ascii=False)
    if audience == "group":
        audience_rule = (
            "这是发到 App 家庭群的周报，收件人是群里的家人，不是单独发给用户的私聊。"
            "请用第三人称或对家人讲述的说法，例如“他这周……”，不要直接对用户说“你”，"
            "也不要提私聊吐槽、亲密关系和过于私人的情绪细节；像在家庭群里自然地向家人说明情况。"
        )
    else:
        audience_rule = (
            "这是单独发给用户的私聊周报，直接对用户说“你”或使用昵称，"
            "可以更亲近、更直接，像你私下跟他念叨这一周；不要写成发给全家的公告。"
        )
    return (
        f"下面是{display_name}上周的健康数据摘要（JSON），包含睡眠、静息心率、步数、血氧、"
        "饮食和部分日期的记录。\n"
        "请完全保持你的人格设定和平时聊天的口吻，把这一周的情况写成一段"
        "自然的话。这不是健康报告，不要写成公文、模板、清单或逐日播报。\n"
        f"{audience_rule}\n"
        "写法：\n"
        "1) 先像平时说话一样起头，说这周整体感觉、最想提醒的一件事，不要先报指标；\n"
        "2) 从摘要里挑一两个真正值得说的细节（比如哪天没睡好、哪天没戴表、饮食缺了几天），"
        "用自然语言带过，不要把每个指标、每一天都念一遍；\n"
        "3) 可以有自己的情绪、吐槽、关心和生活感，句子有长有短，不要固定句数；\n"
        "4) 缺失的健康记录自然提醒一句即可，不要变成流水账；日期范围可以自然带出"
        "（周一到周日），但不要逐日列数据；饮食数据中的「没吃」就是没有记录该餐，"
        "按没吃处理，不要改成“没记录/忘记记”，也不要编造吃了什么；\n"
        "5) 最后自然收尾，不要标语式结尾。\n"
        "要求：只使用给定事实，不要编造数值、日期或菜品；不要用 Markdown、标题、列表；"
        "不要出现“数据摘要”“JSON”“周报模板”这类词；不要机械化地按日期逐条汇报。\n"
        f"数据：{data}"
    )


def group_relation_prompt(meta: dict) -> str:
    """给群聊 LLM 注入家庭身份，避免把长辈当陌生人。"""
    group_name = str(meta.get("group_name") or "家庭群")
    owner_name = str(meta.get("owner_name") or "群主")
    sender_name = str(meta.get("sender_name") or "群成员")
    sender_relation = str(meta.get("sender_relation") or "").strip()
    bot_relation = str(meta.get("bot_relation") or "").strip()
    members = meta.get("members") or []

    lines = [
        "【App 家庭群身份】",
        f"这是「{group_name}」家庭群。群主是{owner_name}。",
    ]
    if bot_relation:
        lines.append(
            f"你是群主的{bot_relation}，请保持你本人的人格、称呼习惯和说话语气。"
        )
    else:
        lines.append(
            "请按你已有的人格设定理解你和群主的关系，不要自行编造新的关系；"
            "保持你本人的人格、称呼习惯和说话语气。"
        )
    lines.append(
        f"现在说话的人是{sender_name}"
        + (f"，身份是群主的{sender_relation}。" if sender_relation else "。")
    )
    if sender_relation in ("妈妈", "母亲"):
        lines.append(
            f"对方是群主的母亲，你要称呼她「阿姨」，语气尊重、自然，不要撒娇、"
            "不要叫群主「老公/宝贝」，也不要主动提两人的私密关系。"
        )
    elif sender_relation in ("爸爸", "父亲"):
        lines.append(
            "对方是群主的父亲，你要称呼他「叔叔」，语气尊重、自然，"
            "不要撒娇或主动提私密关系。"
        )
    elif sender_relation in ("爷爷", "奶奶", "外公", "外婆"):
        lines.append(
            f"对方是群主的长辈，称呼要按「{sender_relation}」来，语气尊重、有耐心。"
        )
    elif sender_relation in ("子女", "孩子"):
        lines.append("对方是群主的孩子，语气要温和、有分寸，不要开成人玩笑。")
    elif sender_relation:
        lines.append(f"对方是群主的{sender_relation}，按这个身份自然称呼和相处。")

    if members:
        lines.append(
            "群成员关系："
            + "、".join(
                f"{item.get('name') or '成员'}（{item.get('relation') or '未设置'}）"
                for item in members[:12]
                if isinstance(item, dict)
            )
            + "。"
        )
    lines.append(
        "在长辈或家人面前，保持你原本的性格，但不要暧昧、不要撒娇、不要泄露"
        "你和群主的私密相处细节；可以正常关心健康、饮食和日常。"
    )
    lines.append(
        "如果群主在私聊里吐槽过室友、学校、作业、课程等现实校园内容，这些属于学校/现实记忆，"
        "被问到时可以自然带出；但和诗梦的亲密/冲突、QQ 网友的争执不算学校内容。"
    )
    lines.append(
        "这是 App 家庭群，不是 QQ 群。QQ 群里有不少只是网友关系，不是现实中的学校同学；"
        "不要把 QQ 群里的玩笑、冲突、称呼和人际互动当成学校生活，也不要在本群主动提起。"
        "回答学校/现实生活相关问题时，优先使用明确的现实、学校或家庭记忆，不要混入 QQ 网友的内容。"
    )
    return "\n".join(lines)


def compare(op: str, value: float, threshold: float) -> bool:
    if op == "gt":
        return value > threshold
    if op == "lt":
        return value < threshold
    return False


def alert_text(
    metric: str,
    value: float,
    threshold: float | None = None,
    when: str | None = None,
) -> str:
    label = METRIC_LABELS.get(metric, metric)
    when_text = when or datetime.now().strftime("%m-%d %H:%M")
    if threshold is None:
        return f"⚠️ 健康警报：{label} {value:g}，时间 {when_text}。请尽快联系。"
    return (
        f"⚠️ 健康警报：{label} {value:g}（设定值 {threshold:g}），"
        f"时间 {when_text}。请尽快联系。"
    )


def compute_fatigue(days: list[dict]) -> dict:
    """港口工人班前/班中疲劳评分（日级，不依赖实时心率）。

    只看最近几天的睡眠、静息心率、HRV；班中连续工作时长由 App 计时，
    两边合起来决定提醒策略。
    """
    score = 0
    reasons: list[str] = []

    sleep = _numbers(days, "sleep_min")
    if sleep:
        avg_sleep = sum(sleep) / len(sleep)
        if avg_sleep < 360:
            score += 35
            reasons.append("平均睡眠不足 6 小时")
        elif avg_sleep < 420:
            score += 20
            reasons.append("平均睡眠偏少")
        if min(sleep) < 300:
            score += 15
            reasons.append("有一晚睡眠不足 5 小时")

    hr = _numbers(days, "hr_rest")
    if hr:
        avg_hr = sum(hr) / len(hr)
        if avg_hr >= 85:
            score += 25
            reasons.append("静息心率偏高")
        elif avg_hr >= 75:
            score += 10
            reasons.append("静息心率略高")

    hrv = _numbers(days, "hrv")
    if hrv and sum(hrv) / len(hrv) < 35:
        score += 15
        reasons.append("HRV 偏低")

    if len(days) < 2:
        score += 10
        reasons.append("健康数据不足")

    score = max(0, min(100, score))
    level = "high" if score >= 60 else "medium" if score >= 30 else "low"
    if not reasons:
        reasons.append("睡眠和心率都比较平稳")
    return {"score": score, "level": level, "reasons": reasons, "days": len(days)}
