import sys

from airbyte_cdk.entrypoint import launch
from source_appsflyer_aggregate import SourceAppsflyerAggregate

if __name__ == "__main__":
    launch(SourceAppsflyerAggregate(), sys.argv[1:])
