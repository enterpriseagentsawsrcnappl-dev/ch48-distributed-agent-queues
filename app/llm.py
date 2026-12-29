"""Model adapter for the worker agent. It summarises a claim; it never decides a claim.

OfflineModel is deterministic and used for tests and the demo. BedrockModel calls Amazon Bedrock through the
Converse API when DIST_MODEL_PROVIDER=bedrock.
"""

from __future__ import annotations

from typing import Protocol

from app.config import Settings


class ClaimModel(Protocol):
    name: str

    def summarize(self, text: str) -> str: ...


class OfflineModel:
    name = "offline-summary-v1"

    def summarize(self, text: str) -> str:
        words = text.split()
        return "Summary: " + " ".join(words[:25])


class BedrockModel:
    """Summarises with a Bedrock model. Needs AWS credentials; not used in tests."""

    name = "bedrock"

    def __init__(self, settings: Settings) -> None:
        import boto3

        self._client = boto3.client("bedrock-runtime", region_name=settings.aws_region)
        self._model_id = settings.bedrock_model_id

    def summarize(self, text: str) -> str:
        resp = self._client.converse(
            modelId=self._model_id,
            messages=[{"role": "user", "content": [{"text": "Summarise this claim note in two sentences. Do not decide it.\n\n" + text}]}],
            inferenceConfig={"maxTokens": 150, "temperature": 0},
        )
        return resp["output"]["message"]["content"][0]["text"].strip()


def build_model(settings: Settings) -> ClaimModel:
    return BedrockModel(settings) if settings.model_provider == "bedrock" else OfflineModel()
