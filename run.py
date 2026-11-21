import os

from dotenv import load_dotenv

load_dotenv()

from app import create_app  # noqa: E402

runner = create_app()


if __name__ == "__main__":
    runner.run(
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "5000")),
        debug=runner.debug,
    )
