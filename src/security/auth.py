"""
Módulo de autenticação challenge-response.
Implementa handshake seguro entre peers usando Ed25519.
"""

import asyncio
import json
import logging
from typing import Optional, Dict, Any, Tuple

from src.security.crypto import CryptoModule
from src.network.protocol import (
    auth_challenge_msg, auth_response_msg,
    serialize, deserialize,
)

logger = logging.getLogger(__name__)


class AuthenticationError(Exception):
    """Erro durante autenticação de peer."""
    pass


class Authenticator:
    """
    Gerencia autenticação challenge-response entre peers.
    
    Protocolo:
    1. Servidor envia challenge com nonce aleatório
    2. Cliente assina o nonce com sua chave privada
    3. Servidor verifica a assinatura
    """

    def __init__(self, crypto: CryptoModule, node_uuid: str,
                 node_id: int, username: str):
        self.crypto = crypto
        self.node_uuid = node_uuid
        self.node_id = node_id
        self.username = username
        self.authenticated_peers: Dict[str, Dict[str, Any]] = {}

    async def authenticate_as_server(self, ws) -> Dict[str, Any]:
        """
        Autentica um peer como servidor (envia challenge).
        
        Returns:
            Dict com informações do peer autenticado.
        Raises:
            AuthenticationError se autenticação falhar.
        """
        # 1. Gera e envia challenge
        nonce = CryptoModule.generate_nonce(32)
        nonce_hex = nonce.hex()
        challenge = auth_challenge_msg(nonce_hex)
        await ws.send(serialize(challenge))

        # 2. Aguarda resposta com timeout
        try:
            response_raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
            response = deserialize(response_raw)
        except asyncio.TimeoutError:
            raise AuthenticationError("Timeout aguardando resposta de autenticação")
        except Exception as e:
            raise AuthenticationError(f"Erro ao receber resposta: {e}")

        # 3. Verifica resposta
        if "result" not in response:
            raise AuthenticationError("Resposta de autenticação inválida")

        result = response["result"]
        public_key_hex = result.get("public_key", "")
        signature_hex = result.get("signature", "")
        peer_uuid = result.get("node_uuid", "")
        peer_node_id = result.get("node_id", 0)
        peer_username = result.get("username", "unknown")

        # 4. Verifica assinatura do nonce
        if not CryptoModule.verify(nonce, signature_hex, public_key_hex):
            raise AuthenticationError(
                f"Assinatura inválida do peer {peer_uuid}"
            )

        peer_info = {
            "node_uuid": peer_uuid,
            "node_id": peer_node_id,
            "username": peer_username,
            "public_key": public_key_hex,
        }

        self.authenticated_peers[peer_uuid] = peer_info
        logger.info(
            "Peer %s (%s) autenticado com sucesso",
            peer_username, peer_uuid[:8]
        )
        return peer_info

    async def authenticate_as_client(self, ws) -> None:
        """
        Autentica como cliente (responde ao challenge).
        
        Raises:
            AuthenticationError se o processo falhar.
        """
        # 1. Recebe challenge
        try:
            challenge_raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
            challenge = deserialize(challenge_raw)
        except asyncio.TimeoutError:
            raise AuthenticationError("Timeout aguardando challenge")
        except Exception as e:
            raise AuthenticationError(f"Erro ao receber challenge: {e}")

        if challenge.get("method") != "auth.challenge":
            raise AuthenticationError("Mensagem recebida não é um challenge")

        nonce_hex = challenge["params"]["nonce"]
        nonce = bytes.fromhex(nonce_hex)
        msg_id = challenge.get("id", "")

        # 2. Assina o nonce
        signature_hex = self.crypto.sign(nonce)

        # 3. Envia resposta
        response = auth_response_msg(
            public_key_hex=self.crypto.public_key_hex,
            signature_hex=signature_hex,
            node_uuid=self.node_uuid,
            node_id=self.node_id,
            username=self.username,
            msg_id=msg_id,
        )
        await ws.send(serialize(response))
        logger.info("Resposta de autenticação enviada")

    def is_authenticated(self, node_uuid: str) -> bool:
        """Verifica se um peer está autenticado."""
        return node_uuid in self.authenticated_peers

    def get_peer_public_key(self, node_uuid: str) -> Optional[str]:
        """Retorna chave pública de um peer autenticado."""
        peer = self.authenticated_peers.get(node_uuid)
        return peer["public_key"] if peer else None