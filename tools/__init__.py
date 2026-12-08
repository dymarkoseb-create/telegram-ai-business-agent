"""Import modułów = ich rejestracja w REGISTRY.

Dodajesz nową zdolność: tworzysz plik tools/<nazwa>.py z register(...),
a tutaj dopisujesz jego import. Reszta agenta zostaje nietknięta.
"""
from . import tasks            # noqa: F401  — aktywne (przypomnienia/zadania/notatki krótkie)
from . import notes            # noqa: F401  — aktywne (drugi mózg: dłuższe notatki + wyszukiwanie)
from . import context          # noqa: F401  — read-only broad recall: listy + notatki + zadania
from . import trends           # noqa: F401  — aktywne (trendy RSS + propozycje postów)
from . import ustawienia       # noqa: F401  — aktywne (strefa czasowa zapisywana w bazie)

# Kolejne moduły wg roadmapy — odkomentuj, gdy gotowe:
from . import calendar       # noqa: F401  — Google Calendar (wymaga OAuth)
from . import gmail          # noqa: F401  — Gmail (wymaga OAuth)
from . import invoices       # noqa: F401  — Faktury 4b (skan + przypomnienia)
from . import orders         # noqa: F401  — zamówienia do dostawców (książka adresowa)
# from . import clients        # noqa: F401  — obsługa klienta
# from . import cantix         # noqa: F401  — wyceny/rysunki bram (Cantix.pro)
# from . import warehouse      # noqa: F401  — inteligentny magazyn
