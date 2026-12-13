################## Demo-01_Initial_Setup_MacOS ################
# 1 — Check Python Version
# 2 — Create Virtual Environment 
# 3 — Install Apache Airflow (Using Constraints)
# 4 — Verify Installation
# 5 — Start Airflow
# 6 - Understanding Home Directory


################################################################
# 1 — Check Python Version
################################################################

# Open terminal and run below commands:

$ python3 --version

################################################################
# 2 — Create Virtual Environment 
################################################################ 

python -m venv airflow-venv 

# Next run

source airflow-venv/bin/activate

# Should have the same Python version in the venv
python --version


################################################################
# 3 — Install Apache Airflow (Using Constraints)
################################################################

AIRFLOW_VERSION=3.2.1

PYTHON_VERSION=3.13

pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"



################################################################
# 4 — Verify Installation
################################################################

$ airflow version 


$ airflow --help

# This will list all the available commands using airflow

$ airflow cheat-sheet

$ airflow info

# Show information about current Airflow and environment


$ cd /Users/loonycorn/airflow 

$ ls -l

# Observe we have airflow.cfg this is the main configuration file

# Open the airflow.cfg in sublime text and show

###########

$ airflow config --help

$ airflow config get-value core default_task_retries

$ airflow config get-value core executor

$ airflow config get-value api host

$ airflow config get-value database sql_alchemy_conn



################################################################
# 5 — Start Airflow
################################################################

# Same terminal window

$ airflow standalone

# scroll the output 
 
# first we can see it Creates default admin user

# Then it initializing the database 

# Airflow will be ready

# Starts the  server process 

# Starts the application 

# Scroll and show

#########################################################
# 6. Understanding Home Directory
#########################################################

# open another terminal and run the below command 
source airflow-venv/bin/activate 

cd ~/airflow

ls -l

# Show the admin password
cat simple_auth_manager_passwords.json.generated 










