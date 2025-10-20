# thesis_ds2db-vv (Main Branch)

This branch contains the **Client Application** used to interact with the **Federated vs. Centralized Execution Comparison Experiment**.

If you want to **run the experiment itself**, switch to the designated branch.  
This branch is meant for **client-side interaction and testing**.

---

## Running the Client

To build and start the client container, run:

```bash
make
```
This will:
Build the required Docker image
Start the client container that connects to the backend experiment infrastructure

## To start he client run:
```bash
docker exec -it client /bin/bash
```
## To clean afterwards:
```bash
make clean
```

