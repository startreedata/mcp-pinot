"""Tell which verified queries no case of an evaluation replays."""

from pydantic import ValidationError

from .evaluation import Corpus
from .findings import Findings
from .request import VerifiedRequest
from .service import VERIFIED, Service


def unreplayed(service: Service, corpus: Corpus) -> list[str]:
    """List the verified queries of approved models that no case checks by its rows.

    A dry run or a refusal doesn't count, because it doesn't show that the query still
    gives the answer that its owner checked.
    """
    replayed = set()
    for case in corpus.cases:
        if case.tool != VERIFIED or case.expect.rows is None:
            continue
        try:
            request = VerifiedRequest.model_validate(case.arguments)
        except ValidationError:
            continue
        # A table can back several models, and its name can be another model's
        # id. Credit only the dataset the service selects for this request.
        entry = service._find(request.dataset, Findings())
        if entry is not None and not request.dry_run:
            replayed.add((entry.model.id, request.id))
    return [
        f"{model_id}: {query.id}"
        for model_id, entry in service.entries.items()
        for query in entry.model.verified_queries
        if (model_id, query.id) not in replayed
    ]
