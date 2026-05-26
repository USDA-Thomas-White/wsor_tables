# Joel Atwood's WSOR table creator script.

#### This tool was created by Joel Atwood around March 2022.
#### The project structure was modified for running in a uv managed virtual environment by Thomas White in May 2026 

Once file extraction has completed you can delete the zipped archive. Double-click on the folder that you just created and look at the contents. Right-click on the 'WSOR Tables Setup and Update.ps1' and choose the 'Run with PowerShell' command.

![img.png](img.png)

 The Powershell setup script will do several useful things:
* Checks for and installs the python uv environment manager on your system if it's not already present.
* Uses uv to create a virtual environment in a .venv folder to isolate this script from the other python installations that may exist on you computer (e.g. ArcGIS).
* Offers to place a shortcut to run the createTables script on your desktop.
* Downloads all the python libraries and modules needed to run the script.
* Activates the virtual environment that was just created.
* Launches the script. 

When the script runs, after downloading the necessary data, it places two folders in the project's root directory that have the tables for the WSOR basins section:
1. Tables_RES
2. Tables_SWE
Each time you run the script it will delete and replace the two folders.
