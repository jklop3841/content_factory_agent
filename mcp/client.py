"""
MCP (Model Context Protocol) Client
用于调用外部 AI 服务（豆包/千问等）
"""
import logging
from typing import Dict, Any, Optional, List, AsyncGenerator
import httpx
import json

logger = logging.getLogger(__name__)


class MCPClientError(Exception):
    """MCP 客户端异常"""
    pass


class MCPClient:
    """
    MCP 协议客户端
    
    用于与 MCP Server 通信，调用外部 AI 工具
    """
    
    def __init__(
        self,
        server_url: str,
        api_key: Optional[str] = None,
        timeout: float = 60.0
    ):
        self.server_url = server_url.rstrip('/')
        self.api_key = api_key
        self.timeout = timeout
        
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        
        self._client = httpx.AsyncClient(
            timeout=timeout,
            headers=headers
        )
        
        self._tools_cache: Optional[List[Dict[str, Any]]] = None
    
    async def list_tools(self) -> List[Dict[str, Any]]:
        """
        获取可用工具列表
        
        Returns:
            List[Dict[str, Any]]: 工具列表
        """
        if self._tools_cache is not None:
            return self._tools_cache
        
        try:
            response = await self._client.get(f"{self.server_url}/tools")
            response.raise_for_status()
            
            data = response.json()
            self._tools_cache = data.get("tools", [])
            
            logger.info(f"Loaded {len(self._tools_cache)} tools from MCP server")
            return self._tools_cache
            
        except httpx.HTTPError as e:
            logger.error(f"Failed to list tools: {e}")
            raise MCPClientError(f"Failed to list tools: {e}")
    
    async def call_tool(
        self,
        tool_name: str,
        arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        调用工具
        
        Args:
            tool_name: 工具名称
            arguments: 工具参数
            
        Returns:
            Dict[str, Any]: 工具返回结果
        """
        payload = {
            "tool": tool_name,
            "arguments": arguments
        }
        
        try:
            logger.debug(f"Calling tool '{tool_name}' with args: {arguments}")
            
            response = await self._client.post(
                f"{self.server_url}/tools/call",
                json=payload
            )
            response.raise_for_status()
            
            result = response.json()
            logger.debug(f"Tool '{tool_name}' returned: {result}")
            
            return result
            
        except httpx.HTTPError as e:
            logger.error(f"Failed to call tool '{tool_name}': {e}")
            raise MCPClientError(f"Tool call failed: {e}")
    
    async def generate_text(
        self,
        prompt: str,
        model: Optional[str] = None,
        temperature: float = 0.7,
        max_tokens: Optional[int] = None,
        **kwargs
    ) -> str:
        """
        生成文本（通用接口）
        
        Args:
            prompt: 提示词
            model: 模型名称
            temperature: 温度参数
            max_tokens: 最大token数
            **kwargs: 其他参数
            
        Returns:
            str: 生成的文本
        """
        return await self.call_tool(
            "generate_text",
            {
                "prompt": prompt,
                "model": model,
                "temperature": temperature,
                "max_tokens": max_tokens,
                **kwargs
            }
        )
    
    async def chat_completion(
        self,
        messages: List[Dict[str, str]],
        model: Optional[str] = None,
        temperature: float = 0.7,
        **kwargs
    ) -> str:
        """
        对话补全
        
        Args:
            messages: 消息列表
            model: 模型名称
            temperature: 温度参数
            **kwargs: 其他参数
            
        Returns:
            str: 生成的回复
        """
        result = await self.call_tool(
            "chat_completion",
            {
                "messages": messages,
                "model": model,
                "temperature": temperature,
                **kwargs
            }
        )
        
        return result.get("content", "")
    
    async def stream_generate(
        self,
        prompt: str,
        model: Optional[str] = None,
        **kwargs
    ) -> AsyncGenerator[str, None]:
        """
        流式生成文本
        
        Args:
            prompt: 提示词
            model: 模型名称
            **kwargs: 其他参数
            
        Yields:
            str: 生成的文本片段
        """
        try:
            payload = {
                "prompt": prompt,
                "model": model,
                "stream": True,
                **kwargs
            }
            
            async with self._client.stream(
                "POST",
                f"{self.server_url}/tools/stream",
                json=payload
            ) as response:
                response.raise_for_status()
                
                async for line in response.aiter_lines():
                    if line.startswith("data: "):
                        data = line[6:]
                        if data == "[DONE]":
                            break
                        try:
                            chunk = json.loads(data)
                            if "content" in chunk:
                                yield chunk["content"]
                        except json.JSONDecodeError:
                            continue
                            
        except Exception as e:
            logger.error(f"Stream generation failed: {e}")
            raise MCPClientError(f"Stream generation failed: {e}")
    
    async def close(self):
        """关闭客户端"""
        await self._client.aclose()


class MCPClientPool:
    """
    MCP 客户端池
    
    管理多个 MCP Server 的连接
    """
    
    def __init__(self):
        self._clients: Dict[str, MCPClient] = {}
    
    def register_client(
        self,
        name: str,
        server_url: str,
        api_key: Optional[str] = None
    ) -> MCPClient:
        """
        注册 MCP 客户端
        
        Args:
            name: 客户端名称
            server_url: MCP Server URL
            api_key: API 密钥
            
        Returns:
            MCPClient: MCP 客户端
        """
        client = MCPClient(server_url, api_key)
        self._clients[name] = client
        logger.info(f"Registered MCP client: {name} -> {server_url}")
        return client
    
    def get_client(self, name: str) -> Optional[MCPClient]:
        """
        获取 MCP 客户端
        
        Args:
            name: 客户端名称
            
        Returns:
            Optional[MCPClient]: MCP 客户端或 None
        """
        return self._clients.get(name)
    
    def list_clients(self) -> List[str]:
        """
        列出所有客户端
        
        Returns:
            List[str]: 客户端名称列表
        """
        return list(self._clients.keys())
    
    async def close_all(self):
        """关闭所有客户端"""
        for client in self._clients.values():
            await client.close()
        self._clients.clear()


# 便捷函数：创建豆包 MCP 客户端
def create_doubao_client(api_key: str, server_url: str = "http://localhost:8001") -> MCPClient:
    """
    创建豆包 MCP 客户端
    
    Args:
        api_key: 豆包 API 密钥
        server_url: MCP Server URL
        
    Returns:
        MCPClient: 豆包 MCP 客户端
    """
    return MCPClient(server_url, api_key)


# 便捷函数：创建千问 MCP 客户端
def create_qwen_client(api_key: str, server_url: str = "http://localhost:8002") -> MCPClient:
    """
    创建千问 MCP 客户端
    
    Args:
        api_key: 千问 API 密钥
        server_url: MCP Server URL
        
    Returns:
        MCPClient: 千问 MCP 客户端
    """
    return MCPClient(server_url, api_key)
