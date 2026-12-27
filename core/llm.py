"""
LLM Client - 大语言模型客户端封装
支持 OpenAI 兼容接口
"""
import os
import logging
from typing import Optional, List, Dict, Any
from functools import lru_cache
from pathlib import Path

from openai import OpenAI
from pydantic import BaseModel
from dotenv import dotenv_values, load_dotenv

# 加载 .env 文件
env_path = Path(__file__).parent.parent / ".env"
if env_path.exists():
    load_dotenv(env_path)

logger = logging.getLogger(__name__)

_DEEPSEEK_ENV = Path("/etc/trend-ai/deepseek.env")
_FLASH_BASE = "https://api.deepseek.com"
_FLASH_MODEL = "deepseek-flash"


def _deepseek_key() -> Optional[str]:
    """仅未配置时返回 None。空配置或读取失败时停用模型，避免误用旧账户。"""
    try:
        with _DEEPSEEK_ENV.open(encoding="utf-8") as stream:
            value = dotenv_values(stream=stream, interpolate=False).get("DEEPSEEK_API_KEY")
            return (value or "").strip()
    except FileNotFoundError:
        value = os.getenv("DEEPSEEK_API_KEY")
        return value.strip() if value is not None else None
    except (OSError, UnicodeError):
        logger.error("Cannot read DeepSeek configuration, LLM disabled.")
        return ""


class LLMClient:
    """
    LLM 客户端封装

    支持 OpenAI 兼容接口（OpenAI, DeepSeek, 通义千问等）
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        model: Optional[str] = None,
        temperature: float = 0.1,
    ):
        """
        初始化 LLM 客户端

        Args:
            api_key: API Key（默认从环境变量读取）
            base_url: API Base URL（默认从环境变量读取）
            model: 模型名称（默认从环境变量读取）
            temperature: 温度参数
        """
        flash_key = _deepseek_key()
        self.flash_only = flash_key is not None or os.getenv("DEEPSEEK_FLASH_ONLY") == "1"
        if self.flash_only:
            self.api_key = flash_key
            self.base_url = _FLASH_BASE
            self.model = _FLASH_MODEL
        else:
            self.api_key = api_key or os.getenv("OPENAI_API_KEY")
            self.base_url = base_url or os.getenv("OPENAI_API_BASE", "https://api.openai.com/v1")
            self.model = model or os.getenv("OPENAI_MODEL", "gpt-4o-mini")
        self.temperature = temperature

        if not self.api_key:
            logger.warning("LLM disabled: no usable API key.")
            self.client = None
        else:
            import httpx
            options = {}
            if self.flash_only:
                options = dict(
                    max_retries=0,
                    http_client=httpx.Client(trust_env=False, follow_redirects=False),
                    organization="", project="",
                )
            self.client = OpenAI(
                api_key=self.api_key,
                base_url=self.base_url,
                timeout=httpx.Timeout(120.0, read=120.0, connect=30.0),
                default_headers={
                    'User-Agent': 'OpenAI-Python/1.0',
                    'Accept': 'application/json',
                },
                **options,
            )
            logger.info("LLM client initialized: %s", self.model)

    def is_available(self) -> bool:
        """检查 LLM 是否可用"""
        return self.client is not None

    def chat(
        self,
        messages: List[Dict[str, str]],
        temperature: Optional[float] = None,
        max_tokens: Optional[int] = None,
        response_format: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        聊天补全

        Args:
            messages: 消息列表
            temperature: 温度参数
            max_tokens: 最大 token 数
            response_format: 响应格式（如 {"type": "json_object"}）

        Returns:
            模型回复内容
        """
        if not self.is_available():
            raise RuntimeError("LLM client not available.")

        kwargs = {
            "model": self.model,
            "messages": messages,
            "temperature": self.temperature if temperature is None else temperature,
            "stream": False,  # 强制非流式响应
        }

        if self.flash_only:
            kwargs["extra_body"] = {"thinking": {"type": "disabled"}}
            kwargs["model"] = _FLASH_MODEL
            max_tokens = min(max_tokens or 2048, 4096)

        if max_tokens:
            kwargs["max_tokens"] = max_tokens

        if response_format:
            kwargs["response_format"] = response_format

        try:
            response = self.client.chat.completions.create(**kwargs)
            if self.flash_only and response.choices[0].finish_reason == "length":
                raise ValueError("Flash output truncated")
            content = response.choices[0].message.content
            if content is None:
                # 某些上游/网关异常场景会返回空 content，统一回落为 ""
                logger.warning("LLM returned empty content (None).")
                return ""
            return str(content)
        except Exception as e:
            if self.flash_only:
                # SDK 的报错可能包含上游原文，调用方会写日志或直接回复用户。
                raise RuntimeError(f"DeepSeek Flash request failed ({type(e).__name__}).") from None
            logger.error(f"LLM chat failed: {e}")
            raise

    def structured_output(
        self,
        messages: List[Dict[str, str]],
        response_model: type[BaseModel],
        temperature: Optional[float] = None,
    ) -> BaseModel:
        """
        结构化输出（使用 Pydantic 模型）

        Args:
            messages: 消息列表
            response_model: Pydantic 模型类
            temperature: 温度参数

        Returns:
            解析后的 Pydantic 模型实例
        """
        # 添加 JSON Schema 提示
        schema = response_model.model_json_schema()
        system_msg = {
            "role": "system",
            "content": f"You must respond with valid JSON matching this schema:\n{schema}"
        }

        response = self.chat(
            messages=[system_msg] + messages,
            temperature=temperature,
            response_format={"type": "json_object"},
        )

        try:
            # 解析为 Pydantic 模型
            import json
            data = json.loads(response)
            return response_model(**data)

        except Exception as e:
            if self.flash_only:
                raise RuntimeError("Invalid DeepSeek Flash structured response.") from None
            logger.error(f"Structured output failed: {e}")
            raise

    def simple_prompt(
        self,
        prompt: str,
        system: Optional[str] = None,
        temperature: Optional[float] = None,
    ) -> str:
        """
        简单提示（单轮对话）

        Args:
            prompt: 用户提示
            system: 系统提示
            temperature: 温度参数

        Returns:
            模型回复
        """
        messages = []

        if system:
            messages.append({"role": "system", "content": system})

        messages.append({"role": "user", "content": prompt})

        return self.chat(messages, temperature=temperature)


# 全局单例
_llm_client: Optional[LLMClient] = None


@lru_cache(maxsize=1)
def get_llm_client() -> LLMClient:
    """获取全局 LLM 客户端单例"""
    global _llm_client
    if _llm_client is None:
        _llm_client = LLMClient()
    return _llm_client


# 便捷函数
def chat(messages: List[Dict[str, str]], **kwargs) -> str:
    """便捷聊天函数"""
    return get_llm_client().chat(messages, **kwargs)


def simple_prompt(prompt: str, **kwargs) -> str:
    """便捷提示函数"""
    return get_llm_client().simple_prompt(prompt, **kwargs)


def structured_output(messages: List[Dict[str, str]], response_model: type[BaseModel], **kwargs) -> BaseModel:
    """便捷结构化输出函数"""
    return get_llm_client().structured_output(messages, response_model, **kwargs)
