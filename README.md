# thesis_ds2db-vv

This branch runs the **microbenchmarking experiment**.
To run the client, use the `main` branch instead.

---

### Running the Experiment

Start the experiment with:

```bash
make
```

This will:

* Build and start all Docker containers
* Run the experiment for approximately **4 hours**

After completion, you will find:

* Experiment logs at:
  `data/log_data/experiment.log`
* Recorded network traffic at:
  `data/networktraffic/docker_stats_<timestamp>.csv`

Once the experiment is done, clean up the environment with:

```bash
make clean
```

---

### Analyzing Results

To analyze the experiment results and reproduce plots, open and run:
`util/analyze_net_traffic.ipynb`

### Requirements
Docker and Docker Compose (for running the experiment)
Python 3.12+ (for analysis) also run:
```bash
pip install -r util/requirements.txt
```
