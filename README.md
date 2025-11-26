# Gateway Service

## Service Overview  
- **Basic Introduction**: This service is required for running back-end services (store service, social service, and assistant service) on localhost, to serve as a API gateway for route forwarding.


## Quick Start

### 1. Modify the Configuration in `config_template.yaml` 
If all required services run on local specified ports, simply copy `config_template.yaml` and rename it to `config.yaml`. If some services are deployed online, modify the configuration as needed.


### 2. Install Dependencies

1. Taking Anaconda as an example, open the terminal, navigate to the `gateway-service` directory, and create a Conda environment named `gateway-env` with `Python 3.13`:  
   ```bash
   conda create -n gateway-env python=3.13 -y
   ```

2. Activate the environment:  
   ```bash
   conda activate gateway-env
   ```

3. Install dependencies:  
   ```bash
   pip install -r requirements.txt
   ```


### 3. Start the Service
Option 1:  
```bash
python app.py
```

Option 2:  
```bash
uvicorn app:app --host 0.0.0.0 --port 5000
```
