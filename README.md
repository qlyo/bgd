Problemu analityczne:
Cel:
Zrozumienie wpływów "early access" na odbiór gry oraz zaangaowanie graczy na platformie Steam

Problem:
Rozmiar danych oraz nieprzygotowane dane

Rozwiązanie:
Stworzenie potoku danych w architekturze ELT wykorzystującego postgres, docker oraz python.

Potencjalne problemy z danymi:
Schema drift - zmiany formatu danych
Zaszumione dane - któtkie nic nie wnoszące recenzje
Brakujące dane - puste recenzje lub brakujące pola

Jak uruchomić:
1. Sklonuj projekt
2. Utwórz folder data/ w folderze projektu
3. Umieść plik z danymi pobranymi ze strony: https://www.kaggle.com/datasets/kieranpoc/steam-reviews/data
4. Zainstaluj potrzebne biblioteki z requirements.txt
5. Będąc w folderze projektu uruchom db za pomocą polecenia "docker compose up -d"
6. Po zakończeniu potoku mozna zweryfikować działanie procesów komendą:
docker exec -it bgd_postgres psql -U admin -d steam_review_db -c "SELECT app_name, ea_positive_reviews, release_positive_reviews FROM gold_early_access_analysis ORDER BY total_reviews DESC LIMIT 10;"
