"""
Módulo de criptografia em memória.
Gerencia par de chaves Ed25519 sem persistência em disco.
As chaves são geradas a cada execução — não há armazenamento.
"""

import logging
import os
from typing import Optional

from nacl.signing import SigningKey, VerifyKey
from nacl.encoding import HexEncoder
from nacl.exceptions import BadSignatureError

logger = logging.getLogger(__name__)


class CryptoModule:
    """
    Gerencia par de chaves Ed25519 do nó (em memória).
    Provê assinatura e verificação de mensagens.

    Comportamento: cada execução do nó gera um novo par de chaves.
    Não há persistência — coerente com o modo memória do projeto.
    """

    def __init__(self, keys_dir: str = ""):
        # keys_dir mantido só para compatibilidade de interface (ignorado)
        self._signing_key: Optional[SigningKey] = None
        self._verify_key:  Optional[VerifyKey]  = None

    @property
    def signing_key(self) -> SigningKey:
        if self._signing_key is None:
            raise RuntimeError(
                "Chaves não carregadas. Chame load_or_generate_keys()."
            )
        return self._signing_key

    @property
    def verify_key(self) -> VerifyKey:
        if self._verify_key is None:
            raise RuntimeError(
                "Chaves não carregadas. Chame load_or_generate_keys()."
            )
        return self._verify_key

    @property
    def public_key_hex(self) -> str:
        """Retorna a chave pública em hexadecimal."""
        return self.verify_key.encode(encoder=HexEncoder).decode()

    async def load_or_generate_keys(self) -> None:
        """Gera novo par de chaves Ed25519 em memória."""
        self._signing_key = SigningKey.generate()
        self._verify_key  = self._signing_key.verify_key
        logger.info("Chaves Ed25519 geradas em memória")

    def sign(self, data: bytes) -> str:
        """Assina dados com a chave privada. Retorna hex."""
        return self.signing_key.sign(data).signature.hex()

    def sign_message(self, message: dict) -> str:
        """Assina o conteúdo de uma mensagem (excluindo campo 'signature')."""
        import json
        msg_copy = {k: v for k, v in message.items() if k != "signature"}
        data = json.dumps(msg_copy, sort_keys=True, ensure_ascii=False).encode()
        return self.sign(data)

    @staticmethod
    def verify(data: bytes, signature_hex: str,
               public_key_hex: str) -> bool:
        """Verifica assinatura Ed25519."""
        try:
            verify_key = VerifyKey(
                public_key_hex.encode(), encoder=HexEncoder
            )
            signature = bytes.fromhex(signature_hex)
            verify_key.verify(data, signature)
            return True
        except (BadSignatureError, Exception) as e:
            logger.warning("Verificação de assinatura falhou: %s", e)
            return False

    @staticmethod
    def verify_message(message: dict, public_key_hex: str) -> bool:
        """Verifica a assinatura de uma mensagem JSON-RPC."""
        import json

        signature_hex = message.get("signature", "")
        if not signature_hex:
            signature_hex = message.get("params", {}).get("signature", "")
        if not signature_hex:
            return False

        # Remove o campo signature para verificar
        if "params" in message:
            msg_copy = {k: v for k, v in message.items() if k != "params"}
            params_copy = {
                k: v for k, v in message["params"].items()
                if k != "signature"
            }
            msg_copy["params"] = params_copy
        else:
            msg_copy = {k: v for k, v in message.items() if k != "signature"}

        data = json.dumps(msg_copy, sort_keys=True, ensure_ascii=False).encode()
        return CryptoModule.verify(data, signature_hex, public_key_hex)

    @staticmethod
    def generate_nonce(length: int = 32) -> bytes:
        """Gera nonce aleatório para challenge-response."""
        return os.urandom(length)