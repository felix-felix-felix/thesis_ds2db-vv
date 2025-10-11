# thesis_ds2db-vv

This branch runs the **ederated vs. Centralized Execution Comparison Experiment**.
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
`util/analyze_tpch_results.ipynb`

### Requirements

To reproduce the experiment, ensure the following setup:

Benchmark Data
Generate the TPC-H benchmark and place the resulting tables in the following locations:

```
data/kafka_data/orders.tbl 
data/psql_data/customer.tbl 
data/psql_data/lineitem.tbl
```

Docker and Docker Compose (for running the experiment)
Python 3.12+ (for analysis) also run:
```bash
pip install -r util/requirements.txt
```
