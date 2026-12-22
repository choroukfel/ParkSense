# Certificats locaux (facultatif)

Certains antivirus (Norton, Avast, Kaspersky...) et proxys d'entreprise déchiffrent le HTTPS avec leur propre
autorité de certification. Windows la connaît, pas les conteneurs : `docker compose build` échoue alors avec
`certificate verify failed`.

Solution : `.\scripts\export_antivirus_ca.ps1`, qui exporte ici le certificat **public** de l'antivirus,
puis reconstruire. Sans antivirus de ce type, il n'y a rien à faire. Les `.crt` ne sont pas versionnés.
