# The 5GMETA Platform

[![License: EUPL-1.2](https://img.shields.io/badge/License-EUPL--1.2-blue.svg)](./LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](./pyproject.toml)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-261230.svg)](https://github.com/astral-sh/ruff)
[![EU H2020 — Grant 957360](https://img.shields.io/badge/EU%20H2020-Grant%20957360-003399)](https://cordis.europa.eu/project/id/957360)
[![GitHub stars](https://img.shields.io/github/stars/Akkodis/5GMETA?logo=github)](https://github.com/Akkodis/5GMETA/stargazers)
[![GitHub forks](https://img.shields.io/github/forks/Akkodis/5GMETA?logo=github)](https://github.com/Akkodis/5GMETA/network/members)
[![GitHub issues](https://img.shields.io/github/issues/Akkodis/5GMETA?logo=github)](https://github.com/Akkodis/5GMETA/issues)
[![Last commit](https://img.shields.io/github/last-commit/Akkodis/5GMETA?logo=github)](https://github.com/Akkodis/5GMETA/commits/main)
[![PRs welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](./CONTRIBUTING.md)

![5GMETA logo.](./5GMETA_logo.png)

An open, data-centric IoT messaging platform for **Connected, Cooperative and Automated Mobility (CCAM)**. 5GMETA acts as a broker between data producers (vehicles, road-side units, sensors) and data consumers (third-party applications and services), adding data management, monetization and cybersecurity functions on top of live data delivery.

> This repository is the maintained successor of the H2020 5GMETA open-source platform. The original project is available at <https://github.com/5gmeta/5gmeta>.

## Table of contents

1. [Introduction](#introduction)
   1. [Overview](#overview)
   2. [User profiles](#user-profiles)
   3. [Low-latency data services](#low-latency)
2. [Terminology](#terminology)
3. [Architecture](#architecture)
   1. [Cloud Platform](#cloud-platform)
   2. [MEC Platform](#mec-platform)
   3. [Sensors and Devices](#sensors-and-devices)
   4. [Third parties](#third-parties)
4. [Repository layout](#repository-layout)
5. [Quick start](#quick-start)
   1. [Install py5gmeta](#install-py5gmeta)
   2. [Run an example](#run-an-example)
   3. [Run the tests](#run-the-tests)
6. [Deployment](#deployment)
7. [Security and credentials](#security-and-credentials)
8. [AKKODIS demonstrator](#akkodis-demo)
9. [Governance and contributing](#governance)
10. [Credits](#credits)
11. [License](#license)
12. [Cite this work](#cite-this-work)
13. [Where to go from here](#where-to-go-from-here)

## Introduction <a name="introduction"></a>

### Overview <a name="overview"></a>

The [5GMETA](https://cordis.europa.eu/project/id/957360) Platform is an open, data-centric Internet of Things (IoT) messaging platform for [Connected and Automated Mobility (CAM)](https://digital-strategy.ec.europa.eu/en/policies/connected-and-automated-mobility) applications and service providers. It creates a CCAM data-monetization ecosystem that lets different stakeholders along the data value chain exploit data more effectively and profitably.

A fundamental principle of the platform is **total decoupling between data producers and data consumers**: producers do not need to be directly connected to consumers. 5GMETA brokers between data producers (vehicles or RSUs) and data consumers (third-party applications or services). It is not a simple publish–subscribe broker — it also provides data management, [data monetization](https://zenodo.org/records/13771538), cybersecurity and data-access mechanisms, including anonymization, encryption, packaging/formatting, computing and sharing.

In contrast with a data lake, 5GMETA provides **live data delivery**: consumers receive data from their subscribed dataflows continuously, with no storage service inside the platform beyond the memory buffering required for streaming.

The platform is designed to operate as a common infrastructure for implementing data pipelines for heterogeneous [CCAM](https://transport.ec.europa.eu/transport-themes/smart-mobility/cooperative-connected-and-automated-mobility-ccam_en) applications, leveraging car-captured data to feed innovative products and services for OEMs, SMEs and high-tech start-ups.

![Platform overview](./docs/images/platform_high_level.jpg)

![Architecture of the 5GMETA Platform](./docs/images/5GMETA_platform_elements.png)

### User profiles <a name="user-profiles"></a>

Three main profiles interact with the platform:

- **CCAM services and applications developers** — consume dataflows and build applications.
- **Sensors and Devices providers** — register and publish dataflows.
- **Infrastructure providers** — operate Cloud and MEC infrastructure.

![User profiles overview](./docs/images/5gmeta_actors.png)

### Low-latency data services <a name="low-latency"></a>

Third parties can request the deployment of a CCAM application on a [MEC](https://www.etsi.org/technologies/multi-access-edge-computing) server of the 5GMETA platform. Direct access to the 5G network of data producers enables swift information retrieval and significantly reduced latency, while the MEC offers optimized edge computing for scalability, reliability and resource utilization.

To protect the integrity of the MEC, deployment follows a strict procedure:

1. **Contact the 5GMETA Operator** — the third party provides the artifacts, including a [Helm chart](https://helm.sh/docs/topics/charts/) and a [VNF descriptor](https://osm.etsi.org/gitlab/vnf-onboarding/osm-packages).
2. **Quarantine** — the operator deploys the application in a dedicated test environment.
3. **Behaviour testing** — the operator validates correct behaviour, proper use of MEC resources and correct access to 5GMETA data.
4. **Deployment in the MEC** — once the tests pass, the third party can deploy on demand using the same procedure used for the MEC pipeline modules.

![Procedure to instantiate a low-latency data service](./docs/images/low-latency-service-deployment.png)

## Terminology <a name="terminology"></a>

- **Geographic data tile** — a way of organizing and distributing large geographic datasets. Each tile represents a specific geographic area, organized into a regular grid. Dividing data into tiles lets users selectively download only the tiles they need. See [Datasets available within tiles](./datasets/README.md).
- **Datatype** — a type of data that Sensors & Devices share and that a MEC pipeline accepts and handles. Supported datatypes include:
  - [ETSI C-ITS](https://www.etsi.org/technologies/automotive-intelligent-transport) messages (CAM, DENM, etc.) converted to JSON.
  - Images in JPG format.
  - Video streams in H.264 (x264 implementation).
- **Dataflow** — a unique flow/stream of produced data shared by a Sensor & Device through a pipeline in a MEC.
- **Pipeline** — a group of modules (containers) running in a MEC to handle a specific datatype. Each module subscribes to a queue/topic, processes the data and generates output into a new queue/topic in the MEC's message broker. Modules are publish–subscribe applications.
- **Instance type** — a configuration of computing resources offered to users:

  | Type       | CPUs | Memory | GPU |
  |------------|------|--------|-----|
  | `small`    | 2    | 2 GB   | no  |
  | `medium`   | 4    | 4 GB   | no  |
  | `large`    | 8    | 8 GB   | no  |
  | `advanced` | 8    | 8 GB   | yes |

  Instance types are identified by a unique `type_id` and a human-readable `type_name`.
- **Third party** — an application/service outside the 5GMETA Platform that consumes 5GMETA data and may push events back to the platform (e.g. a CCAM application).

![Example of C-ITS datatype](./docs/images/cits-example.png)

![Example of instance types](./docs/images/instancetypes.png)

## Architecture <a name="architecture"></a>

The platform has three main components — **Cloud**, **MEC** and **Sensors & Devices** — plus the third-party applications that consume its data.

| Component | Modules | Description |
|-----------|---------|-------------|
| [Cloud Platform](https://github.com/Akkodis/cloud-platform) | [API server](https://github.com/Akkodis/cloud-platform/tree/main/src/apiserver) | Main API used by MECs to access Cloud services; merges cloudinstance-ap, dataflow-api, license-api and discovery-api. |
| | [Apache APISIX](https://apisix.apache.org/) | API gateway for the Cloud Platform. |
| | [Keycloak](https://www.keycloak.org/) | Identity and access management (Keycloak Kubernetes Operator, PostgreSQL backend). |
| | [Dashboard](https://github.com/Akkodis/dashboard) | Graphical interface for data consumers. |
| | [5GMETA Kafka](https://github.com/Akkodis/cloud-platform/blob/main/deploy/helm/cloud-platform-chart/charts/confluentic-apachekafka-chart/README.adoc) | Maintained fork of Confluent Kafka for C-ITS data exchange. |
| | [MariaDB](https://mariadb.org/) | DBMS for dataflows and discovery. |
| [MEC Platform](https://github.com/Akkodis/mec-platform) | [Apache ActiveMQ](https://activemq.apache.org/) | Message broker deployed in the MEC. |
| | [API server](https://github.com/Akkodis/mec-platform/tree/main/src/apiserver) | Main MEC API; merges edgeinstance-api and registration-api. |
| | [video-stream-broker](https://github.com/Akkodis/mec-platform/tree/main/src/video-broker) | WebRTC-based proxy interfacing with APISIX for video streams on the MEC. |
| | [Apache APISIX](https://apisix.apache.org/) | API gateway for the MEC Platform. |
| [Sensors and Devices](https://github.com/Akkodis/sensors-and-devices) | | Vagrant files and Python code to simulate/test a vehicle. |

### Cloud Platform <a name="cloud-platform"></a>

The Cloud Platform is deployable in any Kubernetes cluster.

![Illustration of the Cloud Platform](./docs/images/Cloud%20Platform.png)

#### py5gmeta for CCAM application development

The platform provides a Python library, [py5gmeta](./src/py5gmeta), to facilitate CCAM application development and interaction with the platform. After the necessary operations, the platform returns the credentials and Kafka topic needed to start consuming data and building an application on top of 5GMETA.

![5GMETA Platform APIs for CCAM applications](./docs/images/api_CAM_applications.png)

### MEC Platform <a name="mec-platform"></a>

![MEC Platform](./docs/images/MEC%20Platform.png)

### Sensors and Devices <a name="sensors-and-devices"></a>

The platform exposes APIs for Sensors & Devices developers to register and manage dataflows. A single [API server](https://github.com/Akkodis/cloud-platform/tree/main/src/apiserver) and [py5gmeta](./src/py5gmeta) allow developers to:

- **Discover** available MECs and their locations based on geographical location and tile coverage, to forward data to the nearest MEC.
- **Register** a dataflow by providing its metadata. The response is a JSON containing the generated dataflow ID, the topic to publish to, and a Boolean indicating whether a consumer is listening for that datatype.

Once a consumer connects, the platform updates the Boolean so data starts flowing to the connected parties, and a keep-alive mechanism determines which dataflows are still active.

![5GMETA Platform APIs for Sensors and Devices developers](./docs/images/api_sensors_devices.png)

Supported sensor datatypes: C-ITS messages in JSON, images, and video streaming.

### Third parties <a name="third-parties"></a>

See [5GMETA Platform interactions with third parties](./third-parties/README.md).

## Repository layout <a name="repository-layout"></a>

This is a monorepo that aggregates the platform components as **git submodules**, plus the shared Python library, documentation, datasets and examples.

```
5gmeta/
├── src/py5gmeta/          # Python client library (common, kafka, activemq)
├── examples/              # Runnable example client + Dockerfile
├── tests/                 # Unit and live integration tests (see Run the tests)
├── datasets/              # Sample C-ITS JSON, images and registration payloads
├── docs/                  # Concepts, tutorials, metering and testing guides
├── cloud-platform/        # submodule: Cloud Platform (API server, Helm, Terraform)
├── mec-platform/          # submodule: MEC Platform (API server, video broker, Helm)
├── sensors-and-devices/   # submodule: vehicle simulation / data producers
├── third-parties/         # submodule: third-party facing documentation
├── CHANGELOG/             # Release notes
└── pyproject.toml         # py5gmeta packaging metadata
```

Clone with all submodules:

```bash
git clone --recursive https://github.com/Akkodis/5GMETA.git
# or, if already cloned:
git submodule update --init --recursive
```

> The submodules use SSH URLs in `.gitmodules`. If you do not have SSH keys configured for GitHub, switch them to HTTPS:
> `git config --global url."https://github.com/".insteadOf "git@github.com:"`

## Quick start <a name="quick-start"></a>

### Install py5gmeta <a name="install-py5gmeta"></a>

Requirements: **Python 3.10+** and `pip`. The video/GStreamer features additionally need PyGObject and GStreamer installed on the host.

```bash
# from the repository root
python -m pip install .

# editable install for development
python -m pip install -e .

# optional extras
python -m pip install ".[gi]"    # GStreamer/PyGObject (video features)
python -m pip install ".[viz]"   # numpy/matplotlib/folium (example notebooks)
python -m pip install ".[dev]"   # pytest, ruff, mypy (development)
```

### Run an example <a name="run-an-example"></a>

[`examples/5gmeta_platform.py`](./examples/5gmeta_platform.py) is an interactive client that authenticates via Keycloak, lists available tiles/datatypes and requests Kafka topics. Configuration is read from the environment (never hardcode credentials):

```bash
export PY5GMETA_PLATFORM_URL="https://cloudplatform.francecentral.cloudapp.azure.com"
export PY5GMETA_USERNAME="your-user"
export PY5GMETA_PASSWORD="your-password"
export PY5GMETA_CLIENT_ID="5gmeta_login"
export PY5GMETA_CLIENT_SECRET="your-client-secret"
python examples/5gmeta_platform.py
```

See the [tutorials](./docs/tutorials/README.md) for producing events, receiving events and video-stream examples.

### Run the tests <a name="run-the-tests"></a>

Tests live in [`tests/`](./tests). Offline unit tests run without any platform access. The **live integration tests** (API, AMQP, Kafka, identity) are skipped automatically unless credentials are provided via `PY5GMETA_*` environment variables — see `tests/envconfig.py` for the full list.

```bash
# run the test suite (live integration tests skip without credentials)
python -m unittest discover -s tests -p '*test.py'

# to enable the live integration tests, export credentials first:
export PY5GMETA_USERNAME="your-user"
export PY5GMETA_PASSWORD="your-password"
export PY5GMETA_CLIENT_SECRET="your-client-secret"
python -m unittest discover -s tests -p '*test.py'
```

Alternatively, with [pytest](https://docs.pytest.org/) (install the `dev` extra first). The test modules are named `*test.py`, so override pytest's default file pattern:

```bash
python -m pytest tests -o python_files='*test.py'
```

Linting uses [Ruff](https://docs.astral.sh/ruff/) (configured in `pyproject.toml`):

```bash
ruff check src tests examples
```

Testing of the full platform deployment is described in [docs/testing/README.md](./docs/testing/README.md).

## Deployment <a name="deployment"></a>

Each component is deployed independently. Before deploying, review the Helm chart values — **credentials are required at install time and are never committed** (see [Security and credentials](#security-and-credentials)).

- **Cloud Platform** — modify the Helm chart values, then follow the [Cloud Platform README](https://github.com/Akkodis/cloud-platform/blob/main/README.md).
- **MEC Platform** — follow the [MEC Platform README](https://github.com/Akkodis/mec-platform/blob/main/README.md).
- **Sensors and Devices** — follow the [Sensors and Devices README](https://github.com/Akkodis/sensors-and-devices/blob/main/README.md).

## Security and credentials <a name="security-and-credentials"></a>

- **Never commit secrets.** Credentials are supplied through environment variables (library, examples, tests) and install-time Helm values / Kubernetes Secrets (platform charts). Committed password defaults have been removed; charts fail fast when required credentials are missing.
- The client library and tests read configuration from `PY5GMETA_*` environment variables.
- Report vulnerabilities privately to **5gmeta@akkodis.com** — see [SECURITY.md](./SECURITY.md).

## AKKODIS demonstrator <a name="akkodis-demo"></a>

A hosted demonstrator is available. Access is currently controlled by **IP whitelisting**: a user must be registered by providing their public IP.

**API server**

- Cloud Platform Swagger UI: <https://cloudplatform.francecentral.cloudapp.azure.com/api/v1/ui/>

**5GMETA Kafka**

- Brokers (bootstrap): `cloudplatform.francecentral.cloudapp.azure.com:31090`, `:31091`, `:31092`
- Schema Registry: <https://cloudplatform.francecentral.cloudapp.azure.com/registry/>
- ksqlDB: <https://cloudplatform.francecentral.cloudapp.azure.com/ksql/>
- Kafka UI: <https://cloudplatform.francecentral.cloudapp.azure.com/kafka-ui/>

**Other services**

- Keycloak: <https://cloudplatform.francecentral.cloudapp.azure.com/identity/admin/>
- Grafana: <https://cloudplatform.francecentral.cloudapp.azure.com/grafana/>
- Dashboard: <https://cloudplatform.francecentral.cloudapp.azure.com/>

**MEC Platform**

- ETSI OSM UI: <https://akkodismec.francecentral.cloudapp.azure.com>
- MEC Grafana: <https://akkodismec.francecentral.cloudapp.azure.com/grafana/>
- MEC API Swagger UI: <https://akkodismec.francecentral.cloudapp.azure.com/api/v1/ui/>

## Governance and contributing <a name="governance"></a>

Contributions are welcome. Please read:

- [Contributing guide](./CONTRIBUTING.md)
- [Code of Conduct](./CODE_OF_CONDUCT)
- [Security policy](./SECURITY.md)
- [Changelog](./CHANGELOG/README.md)

## Credits <a name="credits"></a>

The work presented in this repository was a collaborative effort by several teams and the following contributors:

- Angel Martin
- Arslane HAMZA-CHERIF
- [Djibrilla Amadou Kountche](https://github.com/dakountche)
- Federico Princiotto
- Felipe Mogollon
- Francesco Aglieco
- Juan Diego Ortega
- Kamel Khenessi
- Khaled Chik
- Laeticia Calice
- Mandimby Ranaivo R.
- Martin Jombe Moukouri
- Mikel Seron
- Mohamed Tarhouni
- Pierre Merdrignac
- Quentin Wephre
- Ricardo Benedetti
- Theo Dupont
- Wisal Mechi

## License <a name="license"></a>

Licensed under the **European Union Public Licence v. 1.2 (EUPL-1.2)** — see [LICENSE](./LICENSE).

## Cite this work <a name="cite-this-work"></a>

Papers published during the project:

1. Apruzzese, Michela, et al. *Connecting Data Providers with Data Consumers: the 5GMETA Data Monetisation Framework.* 2023 IEEE 47th Annual Computers, Software, and Applications Conference (COMPSAC). IEEE, 2023.
2. Mogollón, Felipe, et al. *Benchmarking 5G MEC and Cloud infrastructures for planning IoT messaging of CCAM data.* 2023 IEEE 26th International Conference on Intelligent Transportation Systems (ITSC). IEEE, 2023.
3. Kountche, Djibrilla Amadou, et al. *Monetization of and Access to in-Vehicle data and resources: the 5GMETA approach.* arXiv preprint arXiv:2208.11335 (2022).
4. Canova, Clara, et al. *Driving Safety & Awareness Cooperative Business Model exploiting the 5GMETA platform.* 2022 IEEE Future Networks World Forum (FNWF). IEEE, 2022.

Project background: <https://cordis.europa.eu/project/id/957360>

## Where to go from here <a name="where-to-go-from-here"></a>

- [Fundamental concepts](./docs/concepts/README.md)
- [Platform monitoring / metering](./docs/metering/README.md)
- [Tutorials](./docs/tutorials/README.md)
- [Third parties](./third-parties/README.md)
- [Datasets and tiles](./datasets/README.md)
- [Testing the platform](./docs/testing/README.md)
