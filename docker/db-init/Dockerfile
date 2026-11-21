# Same image as the server so we get sqlcmd (mssql-tools18) without a second dependency.
FROM mcr.microsoft.com/mssql/server:2022-CU28-ubuntu-22.04
COPY init.sh /init.sh
ENTRYPOINT ["/bin/bash", "/init.sh"]
