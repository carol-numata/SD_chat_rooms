"""
Ponte (gateway) entre o navegador e o ChatNode.

Expõe um servidor WebSocket "amigável" para o browser (sem o handshake
Ed25519 usado entre peers) e traduz comandos JSON simples em chamadas à
API pública do ChatNode — exatamente a mesma API que o ChatCLI usa.
"""

from src.web.gateway import WebGateway

__all__ = ["WebGateway"]
