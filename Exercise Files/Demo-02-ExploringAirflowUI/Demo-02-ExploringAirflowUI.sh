##################### demo02_exploring_airflow_UI ################### 
# 1: Choose the Right DAG
# 2: Unpause  and Trigger the DAG ( Which have branching )
# 3: Understanding the Trigger and Run Details(Grid View)
# 4: Task-Level Details (Task Instance Details)
# 5: Graph View (Graphical Representation)
# 6 : Admin Section
# 7 : Browse Section


#########################################################
# 1: Choose the Right DAG
#########################################################

Open airflow with username and password using : http://localhost:8080

From Airflow UI page


# Click on "Dags" From the left menu bar

# We can see here list of DAGs 

# Click on the List View and show


#########################################################
# 2: Unpause  and Trigger the DAG ( Which have branching )
#########################################################


# DO NOT click through to the DAG first

# Now lets Type  "example_branch_operator" from the top "Search Dags" bar

On the top right side of the DAG row:

    Toggle the switch -> turn it ON

    If it is ON, it becomes Active and uns automatically

   
#########################################################
# 3: Understanding the Trigger and Run Details(Grid View)
#########################################################
# Now click through to the DAG

 	At the Left we can see the info of which and task got executed, skipped and all

 	Green → Success, Red → Failed, Blue → Running, Grey → No status, Dark Green → Success with retries


# On this Overview page on the left side with the boxes

	Click on the tall bar showing the DAG run

	Click on the individual boxes (pink and green) for the task status

	Click on Asset Events, Audit Log, Code, Details

# Trigger a new run on the DAG and show the Trigger UI

# Make sure you expand the "Advanced Options"	

# There will be two runs on the left


# Now click on on the "example_branch_operator" at the top-left of the screen (this will take you to the main overview page) 

# Click on each of the tabs

Runs
Tasks
Calendar (hover over a green box on the calendar)
Backfills
Audit Log
Code
Details

################################################################
# 4: Graph View (Graphical Representation)
###############################################################


Below the DAG name (top left), Click the Graph icon
(or press shortcut key G)

	This opens the graphical representation of the DAG.

	Zoom into the graph

	At the bottom left click on "+" button to zoom in and see the flow and the dependencies

	Click on the gear icon at the top right of the page

		Click on the Graph Direction ( graph.directionUp)

# Go back to the "Grid View"


##################################################################
# 6 : Other sections
##################################################################

# Just hover over "Browse"

# Hover over "Admin"

# No need to go into any of the options here yet










