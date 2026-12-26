#!/usr/bin/env bash
set -u

echo "=== 1. Сборка benchmark_lab_v2.cpp с отладочными символами (-g) ==="
g++ -std=c++17 -O2 -g -Wall -Wextra -o benchmark benchmark_lab_v2.cpp

echo "=== 2. Проверка чтения конфигурации ==="
./benchmark --check-config config.txt

echo "=== 3. Фаззинг чтения конфигурации через zzuf (PDF: -r 0.038) ==="
if command -v zzuf >/dev/null 2>&1; then
    for s in 1 2 3 4 5; do
        echo "--- zzuf seed=$s ---"
        zzuf -r 0.038 -s "$s" ./benchmark --check-config config.txt || true
    done
else
    echo "zzuf не установлен. Установите: sudo apt-get install zzuf"
fi

echo "=== 4. Тест падения и инструкции для core dump + gdb ==="
echo "Выполните вручную:"
echo "  ulimit -c unlimited"
echo "  sudo sysctl -w kernel.core_pattern=core"
echo "  ./benchmark --crash-test"
echo "  gdb ./benchmark core"
echo "  (gdb) bt"
