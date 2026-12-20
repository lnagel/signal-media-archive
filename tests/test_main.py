import pytest

from sma.__main__ import main


def test_unknown_command_exits() -> None:
    with pytest.raises(SystemExit):
        main(["nope"])


@pytest.mark.parametrize("command", ["serve", "health"])
def test_commands_dispatch(command: str) -> None:
    assert isinstance(main([command]), int)
