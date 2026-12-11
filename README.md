# net_bench

Результаты сетевого бенчмарка: данные измерений, гистограммы RTT и отчёт.

## Содержимое

| Файл | Описание |
|------|----------|
| `cycles_2kb_10m.csv` | Данные измерений, сообщения 2 КБ, серия 10m |
| `cycles_2kb_50k.csv` | Данные измерений, сообщения 2 КБ, серия 50k |
| `rtt_histogram_10m.png` | Гистограмма RTT, серия 10m |
| `rtt_histogram_50k.png` | Гистограмма RTT, серия 50k |
| `test_planning.md` / `.pdf` | План тестирования |
| `Отчет_ИСИС_Кашников_Калиниченко_3О-312.docx` | Итоговый отчёт |
| `md2pdf.ps1` | Скрипт конвертации Markdown в PDF для Win |

## Конвертация Markdown в PDF (Windows)

Из папки со скриптом:

```powershell
# один файл -> test_planning.pdf рядом с ним
powershell -ExecutionPolicy Bypass -File .\md2pdf.ps1 .\test_planning.md

# все .md в текущей папке
powershell -ExecutionPolicy Bypass -File .\md2pdf.ps1 .
```
