# 001: SQLite en el dispositivo

**Problema.** El dispositivo puede quedarse sin red o apagarse, y los eventos sin enviar no se pueden perder.

**Decisión.** Cada evento se guarda en SQLite antes de enviarlo. No necesita servidor, viene con Python y no deja escrituras a medias.

**Alternativas**
- Archivo JSON o CSV: se puede corromper si el proceso muere mientras escribe.
- Redis: otro servidor que mantener en el dispositivo.
- Cola en memoria: se pierde al reiniciar.

**Límites**
- La cola no borra los eventos ya enviados. Con el disco lleno, los nuevos no se guardan, pero los anteriores siguen intactos.
- Está pensada para un solo proceso por dispositivo.
