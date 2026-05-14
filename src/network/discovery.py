"""
Serviço de Descoberta de Peers.
Usa UDP multicast para LAN e bootstrap nodes para WAN.
"""

import socket
import asyncio
import json
import logging
import struct
from typing import Dict, Any, Optional, Callable, Awaitable

from src.config import NodeConfig, BUFFER_SIZE

logger = logging.getLogger(__name__)


class DiscoveryProtocol(asyncio.DatagramProtocol):
    """Protocolo UDP para descoberta via multicast."""

    def __init__(self, on_peer_discovered: Callable[[Dict[str, Any], tuple], Awaitable]):
        self._on_peer_discovered = on_peer_discovered
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple):
        try:
            message = json.loads(data.decode())
            if message.get("type") == "discovery.announce":
                # Agenda callback no event loop
                asyncio.ensure_future(
                    self._on_peer_discovered(message, addr)
                )
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.debug("Pacote de descoberta inválido de %s: %s", addr, e)

    def error_received(self, exc):
        logger.warning("Erro no protocolo de descoberta: %s", exc)


class DiscoveryService:
    """
    Serviço de descoberta de peers.
    
    - Anuncia presença via UDP multicast periodicamente
    - Escuta anúncios de outros peers
    - Mantém tabela de peers descobertos
    - Fallback para bootstrap nodes via WebSocket
    """

    def __init__(self, config: NodeConfig, public_key_hex: str = ""):
        self.config = config
        self.public_key_hex = public_key_hex

        # Peers descobertos: {node_uuid: info}
        self.discovered_peers: Dict[str, Dict[str, Any]] = {}

        # Callbacks
        self._on_peer_found: Optional[Callable] = None

        # Transporte UDP
        self._transport = None
        self._protocol = None

    def set_public_key(self, public_key_hex: str) -> None:
        """Define chave pública para anúncios."""
        self.public_key_hex = public_key_hex

    def set_on_peer_found(self, callback: Callable) -> None:
        """Define callback quando novo peer é descoberto."""
        self._on_peer_found = callback

    async def start_listener(self) -> None:
        """Inicia listener UDP multicast."""
        loop = asyncio.get_event_loop()

        try:
            # Cria socket UDP multicast
            sock = socket.socket(
                socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP
            )
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

            # Tenta SO_REUSEPORT (disponível em Linux/macOS)
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except (AttributeError, OSError):
                pass

            sock.bind(("", self.config.multicast_port))

            # Configura grupo multicast
            group = socket.inet_aton(self.config.multicast_group)
            mreq = group + socket.inet_aton("0.0.0.0")
            sock.setsockopt(
                socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq
            )
            sock.setblocking(False)

            self._transport, self._protocol = await loop.create_datagram_endpoint(
                lambda: DiscoveryProtocol(self._handle_discovery),
                sock=sock,
            )
            logger.info(
                "Discovery listener iniciado em %s:%d",
                self.config.multicast_group, self.config.multicast_port
            )
        except OSError as e:
            logger.warning(
                "Não foi possível iniciar multicast (normal em alguns ambientes): %s", e
            )

    async def announce(self) -> None:
        """Loop de anúncio periódico via UDP multicast."""
        # Aguarda um pouco para o listener iniciar
        await asyncio.sleep(1)

        while True:
            try:
                await self._send_announcement()
                await asyncio.sleep(self.config.heartbeat_interval * 2)
            except asyncio.CancelledError:
                logger.info("Discovery: anúncio encerrado")
                break
            except Exception as e:
                logger.debug("Erro no anúncio de descoberta: %s", e)
                await asyncio.sleep(5)

    async def _send_announcement(self) -> None:
        """Envia anúncio UDP multicast."""
        message = {
            "type": "discovery.announce",
            "node_uuid": self.config.node_uuid,
            "node_id": self.config.node_id,
            "host": self._get_local_ip(),
            "port": self.config.port,
            "username": self.config.username,
            "public_key": self.public_key_hex,
        }
        data = json.dumps(message).encode()

        try:
            sock = socket.socket(
                socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP
            )
            sock.setsockopt(
                socket.IPPROTO_IP, socket.IP_MULTICAST_TTL,
                struct.pack("b", 2)
            )
            sock.sendto(
                data,
                (self.config.multicast_group, self.config.multicast_port)
            )
            sock.close()
        except OSError as e:
            logger.debug("Erro ao enviar anúncio multicast: %s", e)

    async def _handle_discovery(self, message: Dict[str, Any],
                                 addr: tuple) -> None:
        """Processa anúncio de peer descoberto."""
        peer_uuid = message.get("node_uuid", "")

        # Ignora próprio anúncio
        if peer_uuid == self.config.node_uuid:
            return

        # Verifica se é novo peer
        is_new = peer_uuid not in self.discovered_peers

        peer_info = {
            "node_uuid": peer_uuid,
            "node_id": message.get("node_id", 0),
            "host": message.get("host", addr[0]),
            "port": message.get("port", 8765),
            "username": message.get("username", "unknown"),
            "public_key": message.get("public_key", ""),
            "addr": addr,
        }

        self.discovered_peers[peer_uuid] = peer_info

        if is_new:
            logger.info(
                "Novo peer descoberto: %s (%s:%d)",
                peer_info["username"],
                peer_info["host"],
                peer_info["port"]
            )
            if self._on_peer_found:
                await self._on_peer_found(peer_info)

    async def connect_to_bootstrap(self) -> None:
        """Conecta a bootstrap nodes configurados."""
        for addr in self.config.bootstrap_nodes:
            if not addr:
                continue
            logger.info("Conectando a bootstrap node: %s", addr)
            # A conexão real é delegada ao NetworkManager
            peer_info = {
                "host": addr.split(":")[0],
                "port": int(addr.split(":")[1]) if ":" in addr else 8765,
                "is_bootstrap": True,
            }
            if self._on_peer_found:
                await self._on_peer_found(peer_info)

    def _get_local_ip(self) -> str:
        """Obtém IP local da máquina."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "127.0.0.1"

    def get_known_peers(self) -> Dict[str, Dict[str, Any]]:
        """Retorna todos os peers descobertos."""
        return dict(self.discovered_peers)

    def stop(self) -> None:
        """Para o serviço de descoberta."""
        if self._transport:
            self._transport.close()