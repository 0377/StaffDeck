"""模型网关线程只接收配置值，不接收调用者的 SQLAlchemy 会话。"""
from __future__ import annotations

from copy import deepcopy
from typing import Any


def model_config_snapshot(config: Any) -> Any:
    """在调用线程加载全部配置并构造未绑定 ORM 的副本，保留协议与加密凭据。"""
    from app.db.models import ModelConfig
    from app.llm.model_config_resolver import ResolvedModelConfig

    # 运行时已解析配置是无 ORM 的不可变值对象，内部 mappingproxy 不支持深拷贝。
    if isinstance(config, ResolvedModelConfig):
        return config

    if isinstance(config, ModelConfig):
        return ModelConfig(**{
            name: deepcopy(getattr(config, name)) for name in ModelConfig.model_fields
        })
    # 兼容引擎单元测试和非 ORM 配置对象；运行时不共享可变配置。
    return deepcopy(config)
