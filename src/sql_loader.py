from config import config

QUERY_MARKER = "-- name:"


def load_queries(file_name: str) -> dict[str, str]:
    """Split a .sql file into named queries, each starting with a '-- name: <query>' line."""
    queries: dict[str, list[str]] = {}
    current = None
    for line in (config.SQL_DIR / file_name).read_text().splitlines():
        if line.startswith(QUERY_MARKER):
            current = line[len(QUERY_MARKER) :].strip()
            queries[current] = []
        elif current is not None:
            queries[current].append(line)
    return {name: "\n".join(lines).strip().rstrip(";") for name, lines in queries.items()}
