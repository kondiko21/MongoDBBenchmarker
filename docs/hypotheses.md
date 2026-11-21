# Hipotezy badawcze

Hipotezy zostały zapisane przed wykonaniem kolejnych pomiarów.

## Hipoteza główna

Czas wykonania zapisu z `writeConcern: "majority"` zależy bezpośrednio od czasu komunikacji z węzłami potrzebnymi do uzyskania kworum. Dla klastra składającego się z `N` węzłów kworum większości wynosi:

`floor(N / 2) + 1`

Primary również zalicza się do kworum, dlatego musi otrzymać potwierdzenie od `floor(N / 2)` węzłów secondary.

Czas zakończenia operacji nie zależy od najwolniejszego węzła całego klastra, ale od najwolniejszego węzła w najszybszym podzbiorze wystarczającym do uzyskania kworum. Wzrost RTT do wymaganych replik powinien powodować zbliżony wzrost czasu operacji, powiększony o czas przetworzenia i zapisania operacji przez secondary.

Zwiększenie liczby węzłów nie musi automatycznie zwiększać sieciowego czasu oczekiwania. Jeżeli wszystkie repliki mają takie same, stałe opóźnienia, koszt uzyskania kworum powinien pozostać zbliżony. Różnica może pojawić się przy zmienności czasów odpowiedzi oraz wskutek dodatkowego obciążenia zasobów przez większą liczbę procesów MongoDB.

W modelu przyjmujemy, że opóźnienia w obu kierunkach są niezależne, jitter ma rozkład normalny, a poszczególne repliki mają niezależne czasy komunikacji. RTT jest sumą opóźnienia w obu kierunkach. Model sieciowy nie obejmuje czasu przetwarzania i kolejkowania po stronie MongoDB.

## Odczyt linearizowalny

Czas odczytu z `readConcern: "linearizable"` powinien zależeć od RTT w podobny sposób jak zapis z `writeConcern: "majority"`. Wynika to z dodatkowej operacji wykonywanej przez primary, która wymaga potwierdzenia przez większość węzłów.

Narzut odczytu linearizowalnego względem zwykłego odczytu z primary powinien być zbliżony do narzutu zapisu `w: "majority"` względem `w: 1`.

## Odczyt majority z primary

Odczyt `primary + majority` powinien mieć czas zbliżony do `primary + local`. Odczyt majority korzysta z danych zatwierdzonych przez większość, ale nie wykonuje dodatkowej operacji wymagającej oczekiwania na potwierdzenia replik.

## Różne opóźnienia replik

Jeżeli repliki mają różne czasy odpowiedzi, czas zapisu `w: "majority"` powinien zależeć od najszybszego podzbioru węzłów wystarczającego do uzyskania kworum. Wolniejsze repliki nie powinny wpływać na czas potwierdzenia operacji, jeżeli kworum może zostać uzyskane bez ich udziału.

## Świeżość odczytów

Odczyty wykonywane z primary nie powinny zwracać wersji starszej od zapisu zakończonego przed rozpoczęciem odczytu.

Odczyty z secondary mogą zwracać starsze wersje, ponieważ replikacja jest wykonywana asynchronicznie. Prawdopodobieństwo nieaktualnego odczytu powinno być największe bezpośrednio po zapisie i zmniejszać się wraz z czasem, który upłynął od jego zakończenia.

Nieaktualny odczyt może wystąpić również przy `secondary + majority`. Potwierdzenie zapisu przez większość nie oznacza, że został on już zastosowany na każdym secondary. `readConcern: "majority"` gwarantuje odczyt danych zatwierdzonych przez większość, ale nie gwarantuje zwrócenia najnowszej wersji dostępnej w klastrze.
