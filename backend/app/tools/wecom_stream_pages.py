"""把同一企微回复分为有稳定身份的流式段落，保持原有单消息字节上限。"""

import os


def stream_max_bytes():
    """服务端可调单段大小，默认沿用存量移动端预算，绝不超过官方协议上限。"""
    value=int(os.environ.get("STAFFDECK_WECOM_STREAM_MAX_BYTES", "1800"))
    if not 256<=value<=20480:
        raise ValueError("STAFFDECK_WECOM_STREAM_MAX_BYTES 必须介于 256 和 20480 字节")
    return value


def split_utf8(text, max_bytes):
    """按完整 Unicode 字符切分，保持正文顺序和所有字符，不截断 UTF-8 字节。"""
    if max_bytes < 4:
        raise ValueError("流式段落上限至少为 4 字节")
    pages=[]
    chars=[]
    size=0
    for char in text:
        width=len(char.encode("utf-8"))
        if size+width>max_bytes:
            pages.append("".join(chars))
            chars=[]
            size=0
        chars.append(char)
        size+=width
    if chars:
        pages.append("".join(chars))
    return pages


def answer_operations(base_id, answer, sent_pages, *, finished, max_bytes):
    """只更新变化段；结束时给每个已显示的段发送 finish，防止退回整篇重发。

    最终审核可能把长草稿替换成短答案；已显示的多余段须更新为完成提示，
    不能让过期草稿继续冒充最终正文。发送成功后由原 transport 更新 sent_pages。
    """
    desired={base_id if index==0 else f"{base_id}:{index+1}":text
        for index,text in enumerate(split_utf8(answer,max_bytes))}
    for sid in sent_pages:
        if sid not in desired:
            desired[sid]="（本段已更新，请以上方最终回复为准。）"
    return [(sid,text,finished) for sid,text in desired.items()
        if finished or sent_pages.get(sid)!=text]
