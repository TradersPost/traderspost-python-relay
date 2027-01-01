"""The answer that says no."""

from starlette.responses import JSONResponse, Response


class Refused(Exception):
    """An answer that says no. Raise it in code of your own: the client gets it as an error of TradersPost."""

    def __init__(self, status: int, code: str, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail

    def response(self) -> Response:
        body = {
            "type": "about:blank",
            "title": self.detail,
            "status": self.status,
            "code": self.code,
            "detail": self.detail,
        }

        return JSONResponse(body, self.status, media_type="application/problem+json")


def not_ready() -> Refused:
    return Refused(503, "not_ready", "Nothing was sent. Try again in a moment.")


def sign_in_ended() -> Refused:
    return Refused(401, "unauthorized", "The sign-in has ended. Sign in again.")


def not_found() -> Refused:
    return Refused(404, "not_found", "There is nothing here.")
