"""Opt-in operational metrics only. No request bodies, tenant labels or tracing."""
from time import monotonic

class CommerceMetrics:
    def __init__(self,enabled):
        self.provider=None
        if enabled:
            from opentelemetry.sdk.resources import Resource
            from opentelemetry.sdk.metrics import MeterProvider
            from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
            self.provider=MeterProvider(resource=Resource.create({"service.name":"ati-commerce"}),
                metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter(timeout=5),export_interval_millis=30000)])
            meter=self.provider.get_meter("ati.commerce")
            self.count=meter.create_counter("ati.commerce.requests",unit="{request}")
            self.latency=meter.create_histogram("ati.commerce.duration",unit="ms")
    def run(self,operation,fn,*args):
        start=monotonic()
        outcome="error"
        try:
            result=fn(*args)
            outcome="ok"
            return result
        finally:
            if self.provider:
                from contextlib import suppress
                with suppress(Exception):
                    attrs={"operation":operation,"outcome":outcome}
                    self.count.add(1,attrs)
                    self.latency.record((monotonic()-start)*1000,attrs)
    def shutdown(self):
        if self.provider:self.provider.shutdown(timeout_millis=5000)
