from agentbrake.cli import build_parser


def test_self_test_command_is_explicit() -> None:
    args = build_parser().parse_args(["self-test"])

    assert args.command == "self-test"
