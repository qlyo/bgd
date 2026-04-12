from pathlib import Path
from dotenv import load_dotenv
from kaggle.api.kaggle_api_extended import KaggleApi

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"


def locate_downloaded_file() -> Path | None:
    candidates = [
        DATA_DIR / "all_reviews" / "all_reviews.csv",
        DATA_DIR / "all_reviews.csv",
    ]
    for path in candidates:
        if path.exists():
            return path
    return None


def download_data(force: bool = False) -> Path:
    load_dotenv()
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    existing_file = locate_downloaded_file()
    if existing_file and not force:
        print(f"Dataset already exists, skipping download: {existing_file}")
        return existing_file

    api = KaggleApi()
    api.authenticate()

    dataset = "kieranpoc/steam-reviews"
    print("Downloading dataset from Kaggle...")
    api.dataset_download_files(dataset, path=str(DATA_DIR), unzip=True)
    print("Download finished.")

    downloaded_file = locate_downloaded_file()
    if not downloaded_file:
        raise FileNotFoundError(
            "Dataset downloaded, but all_reviews.csv was not found in expected locations."
        )

    print(f"Dataset ready: {downloaded_file}")
    return downloaded_file


if __name__ == "__main__":
    download_data()