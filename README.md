# fleet

A daemon (`fleetd`) and a CLI that run coding agents in Rex terminal tabs, one ticket per tab, with a queue, capacity limits and a read-only dashboard. Early development; the CLI ships as `fleet-next` while it overlaps with the shell version.

## Install

Installs go through mise; `fleetd` runs as a mise user service. Add the snippet from [docs/install.md](docs/install.md) to your mise config, then:

```sh
mise install
mise bootstrap services apply
```

The release holds one archive per macOS target with both `fleet-next` and `fleetd`.
