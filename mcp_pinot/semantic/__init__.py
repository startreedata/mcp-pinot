"""The semantic layer: owners define the metrics of their tables, and callers name them.

``loader`` reads the model files, and ``binding`` connects a model with the facts about
its table, which ``physical`` reads. ``service`` takes the requests. ``catalog`` finds
the metrics for a question, and ``question``, ``verified`` and ``lookup`` answer the
rest. There, ``resolver`` and ``windows`` settle the names, the values and the time, and
``budget`` holds the request against the limits. ``compiler`` or ``templates`` write the
SQL, ``source`` and ``engine`` run it, and ``answers`` and ``results`` write what comes
back.

``guard``, ``looks``, ``syntax``, ``aggregates`` and ``slips`` only judge SQL that a
person or an agent wrote. ``cli`` has the commands for the owners of models, with
``draft`` and ``checks``.
"""
