# -*- coding: utf-8 -*-
"""
报警消息处理公共工具。

``device_id`` / ``channel`` 在配置中作为字符串键使用，上游可能以整数或浮点数上报，
需要统一规范化后才能与配置比对。
"""
import json

IMAGE_LOG_PREVIEW_LEN = 10
IMAGE_LOG_ELLIPSIS = '...'


def truncate_image_for_log(image, limit=IMAGE_LOG_PREVIEW_LEN, ellipsis=IMAGE_LOG_ELLIPSIS):
    """把 image 字段截断为日志预览形式：仅保留前 ``limit`` 个字符，超出时追加省略号。"""
    if not isinstance(image, str) or limit < 0:
        return image
    if len(image) <= limit:
        return image
    return image[:limit] + ellipsis


def sanitize_alarm_for_log(alarm, limit=IMAGE_LOG_PREVIEW_LEN):
    """返回用于日志输出的报警字典副本，其中 image 字段已截断，原始字典不受影响。"""
    if not isinstance(alarm, dict) or 'image' not in alarm:
        return alarm
    sanitized = dict(alarm)
    sanitized['image'] = truncate_image_for_log(sanitized.get('image'), limit)
    return sanitized


def truncate_image_in_json_text(json_text, limit=IMAGE_LOG_PREVIEW_LEN, **dumps_kwargs):
    """解析 JSON 文本并仅截断其中 image 字段后重新序列化，其余字段与格式保持不变。"""
    try:
        data = json.loads(json_text)
    except (TypeError, ValueError):
        return json_text
    if not isinstance(data, dict) or 'image' not in data:
        return json_text
    sanitized = sanitize_alarm_for_log(data, limit)
    try:
        return json.dumps(sanitized, **dumps_kwargs)
    except (TypeError, ValueError):
        return json_text


def normalize_alarm_key(value):
    """把设备ID / 通道号规范化为配置键使用的字符串形式。

    - ``None`` -> ``''``；
    - 整型按十进制字符串处理（``1`` -> ``'1'``）；
    - 兼容上游以浮点数上报的整数（``1.0`` -> ``'1'``）；
    - 其余值去除首尾空白后原样返回。
    """
    if value is None:
        return ''
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, int):
        return str(value)
    text = str(value).strip()
    # 容忍 1.0 / 2.0 这类浮点写法，避免与配置键 "1" 匹配不上
    if text.endswith('.0'):
        head = text[:-2]
        if head.isdigit() or (head.startswith('-') and head[1:].isdigit()):
            return head
    return text
