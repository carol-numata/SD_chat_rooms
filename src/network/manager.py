"""
Network Manager.
Gerencia conexões WebSocket, aceita/inicia conexões e roteia mensagens.
"""

import asyncio
import json
import random
import logging
import time
from typing import Dict, Optional, Any, Callable, Awaitable, Set

import websockets
from websockets.server import serve
from websockets.exceptions import ConnectionClosed

from src.config import NodeConfig, PeerStatus, Methods
from src.network.protocol import serialize, deserialize
from src.security.auth import Authenticator
from src.security.crypto import CryptoModule

logger = logging.getLogger(__name__)


class PeerConnection:
    """Representa uma conexão autenticada com um peer."""

    def __init__(self, ws, node_uuid: str, node_id: int,
                 username: str, public_key: str = ""):
        self.ws = ws
        self.node_uuid = node_uuid
        self.node_id = node_id
        self.username = username
        self.public_key = public_key
        self.connected_at = time.monotonic()
        self.last_seen = time.monotonic()
        self.status: PeerStatus = PeerStatus.ALIVE

    def update_seen(self):
        self.last_seen = time.monotonic()
        self.status = PeerStatus.ALIVE


class NetworkManager:
    """
    Gerencia todas as conexões WebSocket do nó.
    
    - Aceita conexões de entrada (server)
    - Inicia conexões de saída (client)
    - Autentica peers via challenge-response
    - Roteia mensagens para handlers registrados
    - Detecta desconexões
    """

    def __init__(self, config: NodeConfig, crypto: CryptoModule):
        self.config = config
        self.crypto = crypto
        self.authenticator = Authenticator(
            crypto, config.node_uuid, config.node_id, config.username
        )

        # Conexões ativas: {node_uuid: PeerConnection}
        self.peers: Dict[str, PeerConnection] = {}

        # Endereços conectados (para evitar duplicação)
        self._connected_addrs: Set[str] = set()

        # Handler para mensagens recebidas
        self._message_handler: Optional[Callable] = None

        # Callback para nova conexão
        self._on_peer_connected: Optional[Callable] = None
        self._on_peer_disconnected: Optional[Callable] = None

        # Servidor WebSocket
        self._server = None

    def set_message_handler(self, handler: Callable[..., Awaitable]) -> None:
        """Define handler principal para mensagens recebidas."""
        self._message_handler = handler

    def set_on_peer_connected(self, callback: Callable) -> None:
        self._on_peer_connected = callback

    def set_on_peer_disconnected(self, callback: Callable) -> None:
        self._on_peer_disconnected = callback

    async def start_server(self) -> None:
        """Inicia servidor WebSocket."""
        self._server = await serve(
            self._handle_incoming,
            self.config.host,
            self.config.port,
            ping_interval=20,
            ping_timeout=10,
            max_size=2**20,  # 1MB max message
        )
        logger.info(
            "Servidor WebSocket iniciado em %s:%d",
            self.config.host, self.config.port
        )
        await self._server.wait_closed()

    async def _handle_incoming(self, ws) -> None:
        """Processa conexão WebSocket de entrada."""
        peer_info = None
        try:
            # Autentica o peer
            peer_info = await self.authenticator.authenticate_as_server(ws)
            peer_uuid = peer_info["node_uuid"]

            # Registra conexão
            conn = PeerConnection(
                ws=ws,
                node_uuid=peer_uuid,
                node_id=peer_info["node_id"],
                username=peer_info["username"],
                public_key=peer_info.get("public_key", ""),
            )
            self.peers[peer_uuid] = conn

            logger.info(
                "Peer conectado (entrada): %s (%s)",
                peer_info["username"], peer_uuid[:8]
            )

            if self._on_peer_connected:
                await self._on_peer_connected(peer_info, ws)

            # Loop de recepção de mensagens
            await self._receive_loop(ws, peer_uuid)

        except Exception as e:
            logger.warning("Erro na conexão de entrada: %s", e)
        finally:
            if peer_info:
                peer_uuid = peer_info["node_uuid"]
                self.peers.pop(peer_uuid, None)
                logger.info(
                    "Peer desconectado: %s",
                    peer_info.get("username", "unknown")
                )
                if self._on_peer_disconnected:
                    await self._on_peer_disconnected(peer_info)

    async def connect_to_peer(self, host: str, port: int) -> Optional[PeerConnection]:
        """
        Inicia conexão WebSocket com um peer.
        Realiza autenticação como cliente.
        """
        addr = f"{host}:{port}"
        if addr in self._connected_addrs:
            return None

        uri = f"ws://{host}:{port}"
        try:
            ws = await asyncio.wait_for(
                websockets.connect(
                    uri,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**20,
                ),
                timeout=10.0,
            )

            # Autentica como cliente
            await self.authenticator.authenticate_as_client(ws)

            # Aguarda informações do peer (via mensagem inicial)
            # O servidor enviará seus dados após autenticar
            peer_uuid = None
            peer_info = {}

            # Tenta extrair info do authenticator
            for puuid, pinfo in self.authenticator.authenticated_peers.items():
                if puuid not in self.peers:
                    peer_uuid = puuid
                    peer_info = pinfo
                    break

            if not peer_uuid:
                # Gera UUID temporário baseado no endereço
                peer_uuid = f"temp-{addr}"
                peer_info = {
                    "node_uuid": peer_uuid,
                    "node_id": 0,
                    "username": "unknown",
                }

            conn = PeerConnection(
                ws=ws,
                node_uuid=peer_uuid,
                node_id=peer_info.get("node_id", 0),
                username=peer_info.get("username", "unknown"),
                public_key=peer_info.get("public_key", ""),
            )
            self.peers[peer_uuid] = conn
            self._connected_addrs.add(addr)

            logger.info(
                "Conectado ao peer (saída): %s (%s:%d)",
                conn.username, host, port
            )

            if self._on_peer_connected:
                await self._on_peer_connected(peer_info, ws)

            # Inicia recepção em background
            asyncio.create_task(self._receive_loop(ws, peer_uuid))

            return conn

        except Exception as e:
            logger.warning("Falha ao conectar a %s: %s", addr, e)
            return None

    async def _receive_loop(self, ws, peer_uuid: str) -> None:
        """Loop de recepção de mensagens de um peer."""
        try:
            async for raw_message in ws:
                try:
                    message = deserialize(raw_message)

                    # Atualiza last_seen
                    if peer_uuid in self.peers:
                        self.peers[peer_uuid].update_seen()

                    # Despacha para handler
                    if self._message_handler:
                        await self._message_handler(
                            message, peer_uuid, ws
                        )
                except json.JSONDecodeError:
                    logger.warning(
                        "Mensagem JSON inválida de %s", peer_uuid[:8]
                    )
                except Exception as e:
                    logger.error(
                        "Erro ao processar mensagem de %s: %s",
                        peer_uuid[:8], e
                    )
        except ConnectionClosed:
            logger.info("Conexão fechada com %s", peer_uuid[:8])
        except Exception as e:
            logger.warning("Erro no loop de recepção de %s: %s", peer_uuid[:8], e)

    async def send_to_peer(self, peer_uuid: str,
                           message: Dict[str, Any]) -> bool:
        """Envia mensagem para um peer específico."""
        conn = self.peers.get(peer_uuid)
        if not conn:
            return False
        try:
            await conn.ws.send(serialize(message))
            return True
        except Exception as e:
            logger.warning(
                "Erro ao enviar para %s: %s", peer_uuid[:8], e
            )
            return False

    async def broadcast(self, message: Dict[str, Any],
                        exclude: Optional[Set[str]] = None) -> int:
        """
        Envia mensagem para todos os peers conectados.
        Retorna número de envios bem-sucedidos.
        """
        exclude = exclude or set()
        sent = 0
        msg_str = serialize(message)

        for peer_uuid, conn in list(self.peers.items()):
            if peer_uuid in exclude:
                continue
            try:
                await conn.ws.send(msg_str)
                sent += 1
            except Exception as e:
                logger.warning(
                    "Falha ao enviar broadcast para %s: %s",
                    peer_uuid[:8], e
                )
        return sent

    async def reconnect_with_backoff(self, host: str, port: int,
                                      max_retries: int = 0) -> Optional[PeerConnection]:
        """
        Tenta reconectar com backoff exponencial.
        """
        max_retries = max_retries or self.config.reconnect_max_retries
        base_delay = self.config.reconnect_base_delay

        for attempt in range(max_retries):
            conn = await self.connect_to_peer(host, port)
            if conn:
                return conn

            delay = base_delay * (2 ** attempt)
            jitter = random.uniform(0, delay * 0.1)
            logger.info(
                "Reconexão tentativa %d/%d para %s:%d (delay: %.1fs)",
                attempt + 1, max_retries, host, port, delay + jitter
            )
            await asyncio.sleep(delay + jitter)

        logger.error(
            "Máximo de tentativas de reconexão atingido para %s:%d",
            host, port
        )
        return None

    def get_peer(self, peer_uuid: str) -> Optional[PeerConnection]:
        """Busca conexão de peer por UUID."""
        return self.peers.get(peer_uuid)

    def get_peer_by_node_id(self, node_id: int) -> Optional[PeerConnection]:
        """Busca conexão de peer por node_id numérico."""
        for conn in self.peers.values():
            if conn.node_id == node_id:
                return conn
        return None

    @property
    def connected_count(self) -> int:
        return len(self.peers)

    async def stop(self) -> None:
        """Para o servidor e fecha todas as conexões."""
        for conn in self.peers.values():
            try:
                await conn.ws.close()
            except Exception:
                pass
        self.peers.clear()

        if self._server:
            self._server.close()
            await self._server.wait_closed()