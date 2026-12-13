################## Demo-01_Initial_Setup_Windows ################
# 1 — Turn On WSL
# 2 — Install Ubuntu
# 3 — Set User Name and Password
# 4 — Install Python & tools
# 5 — Start Airflow

################################################################
# 1 — Turn On WSL
################################################################

# Go to the home page and click on the start menu
# Search for ' Turn Windows features'
# Now we can see a option called " Turn Windows features on or off" --> Open it
# At the bottom we can see Windows Subsystem for Linux , ---> Check the box next to it --> Click ok
# This will setup WSL on our windows machine
# Once the setup compleate we should restart the machice, ---> click on restart now

################################################################
# 2 — Install Ubuntu
################################################################

# After restart, back to start menu and search for Microsoft Store and click on Open
# On the search bar search 'ubuntu' and select that
# Now click on Get and it will start the installation 
# Now click on open to open the linux terminal

################################################################
# 3 — Set User Name and Password
################################################################

# Wait for sometime and then the terminal shows to enter new UNIX username
# user name : loonycorn
# New Password : RunLoonycorn
# Retype new password: RunLoonycorn


# Now update all the componets of ubuntu distribution
sudo apt update 
sudo apt upgrade

################################################################
# 4 — Verify Python, Install Pip & Virtual Environment
################################################################

python --version



sudo apt install python3-pip 










