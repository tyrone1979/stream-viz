"""StreamViz probe: black-box testing of loss and freshness contracts.

The package has four parts:

``adapters``   one file per system under test; the only SUT-specific code
``sink``       the consumer pipeline that is being tested
``checks``     the oracles, defined over measured quantities only
``runner``     execution and JSON records

Typical use::

    from streamviz_probe.spec import LoadSpec, RunSpec, SinkSpec
    from streamviz_probe.runner import run

    rec = run(RunSpec(sut="redis", address="10.0.0.5:6379",
                      load=LoadSpec(rate=600, duration_s=8),
                      sink=SinkSpec(policy="drop_oldest", capacity=8)))
    print(rec["verdict"])
"""

__version__ = "0.3.0"

__all__ = ["__version__"]
