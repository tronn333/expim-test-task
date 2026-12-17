"""Обеспечивает импорт пакета `app` из корня проекта при запуске pytest."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
