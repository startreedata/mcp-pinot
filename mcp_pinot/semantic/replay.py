"""Tell which verified queries no case of an evaluation replays."""

from .evaluation import Corpus
from .loader import Loaded


def unreplayed(loaded: Loaded, corpus: Corpus) -> list[str]:
    """List the verified queries of approved models that no case checks by its rows.

    A dry run or a refusal doesn't count, because it doesn't show that the query still
    gives the answer that its owner checked.
    """
    replayed = {
        (case.arguments.get("dataset"), case.arguments.get("id"))
        for case in corpus.cases
        if case.tool == "run_verified_query" and case.expect.rows is not None
    }
    return [
        f"{model.id}: {query.id}"
        for model in loaded.models.values()
        if model.status == "approved"
        for query in model.verified_queries
        if not {(model.id, query.id), (model.dataset.table, query.id)} & replayed
    ]
