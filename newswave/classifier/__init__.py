"""Isolated Claude news classifier. Must never import execution/risk/strategy/alpaca (Spec §33)."""
from newswave.classifier.client import NewsClassifier
from newswave.classifier.parser import ClassificationParseError, parse_classification

__all__ = ["NewsClassifier", "ClassificationParseError", "parse_classification"]
