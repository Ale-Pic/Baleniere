# I pacchetti necessari per eseguire questo codice sono pyspark, random, math, tkinter, numpy e time. Per brevità,
# chiameremo pyspark "ps" e tkinter "tk".
# NOTA BENE: prima di avviare il programma, va aperto un database Neo4J di nome "neo4j" e password "12345678".
import pyspark as ps
import random
import math
import tkinter as tk
import time
import numpy
from numpy import random
from neo4j import GraphDatabase, basic_auth

# Ora definiamo tutte le funzioni da usare in seguito.


def impostatore():
    # Questa funzione trasforma in variabili manipolabili i parametri scelti nella schermata iniziale
    # generata all'avvio del codice. NON HA EFFETTO SULL'ALGORITMO.
    global campominimo, campomassimo, numeroelementi, numerocentroidi, iterazioni, b, numeroprocessori, numerobalene
    global torneo
    campominimo = float(minimo.get())
    campomassimo = float(massimo.get())
    numeroelementi = elementi.get()
    numerocentroidi = centroidi.get()
    iterazioni = volte.get()
    b = float(forma.get())
    numeroprocessori = processori.get()
    numerobalene = balene.get()
    torneo = float(selezionatore.get())
    base.destroy()


def creabalena():
    # Questa funzione genera per una balena un insieme di centroidi casuali, con cardinalità pari al valore di
    # "numerocentroidi"; la dimensione dei centroidi è pari a "numeroelementi". Per farlo, vengono create
    # liste vuote in numero pari a "numerocentroidi"; ogni lista è riempita con una serie di numeri
    # appartenenti all'intervallo ("campominimo", "campomassimo") generati da un'uniforme.
    # Una volta riempite, viene restituita la lista di queste liste.
    primicentroidi = list()
    for centroide7 in range(numerocentroidi):
        centroideindividuale = list()
        for elemento in range(numeroelementi):
            centroideindividuale.append(random.uniform(campominimo, campomassimo))
        primicentroidi.append(centroideindividuale)
    return primicentroidi


def distanzaeuclidea(punto, punto2):
    # Questa funzione calcola la distanza euclidea tra due punti, che devono essere passati
    # come due vettori/liste che contengono le coordinate ordinate dei punti. Il calcolo della distanza euclidea
    # è effettuato inizializzando la somma a 0 e poi aggiungendovi i quadrati delle differenze tra ogni coppia
    # di elementi dei due vettori appartenenti alla stessa dimensione, quindi le coppie (x1, y1), (x2, y2)...
    # fino a (xn, yn). Viene infine restituita la radice quadrata di questa somma finale.
    somma = 0
    for dimensione in range(len(punto)):
        somma = somma+(punto[dimensione]-punto2[dimensione])**2
    return somma**0.5


def distanzatrabalene(primabalena, secondabalena):
    # Questa funzione calcola la distanza tra due balene. Per capire il funzionamento,
    # vedi il punto 2.1 della funzione "aggiornabalene".
    distanzine = list()
    for numerocentroide in range(numerocentroidi):
        distanzine.append(distanzaeuclidea(primabalena[numerocentroide],
                                           secondabalena[numerocentroide])/(numeroelementi**0.5))
    return distanzine


def amplificabalena(lista, costante):
    # Questa funzione moltiplica gli elementi di tutti i centroidi di una balena
    # per una costante; sarà usata in "aggiornabalene" con la costante C.
    amplificazione = list()
    for centroide1 in lista:
        nuovocentroide = list()
        for elemento in centroide1:
            nuovocentroide.append(costante * elemento)
        amplificazione.append(nuovocentroide)
    return amplificazione


def esplora(lista, lontananze, costante):
    # Questa funzione aggiorna le posizioni delle balene quando è scelta una tecnica di esplorazione o accerchiamento.
    # Vedi il punto 4.3 della funzione "aggiornabalene".
    aggiornamento = list()
    for centroide2 in range(len(lista)):
        nuovocentroide = list()
        for elemento in range(len(lista[centroide2])):
            nuovocentroide.append(lista[centroide2][elemento] - costante * lontananze[centroide2])
        aggiornamento.append(nuovocentroide)
    return aggiornamento


def dipanatore(dato):
    # Questa funzione permette di eseguire più facilmente la mappatura. Viene preso un dato per volta
    # e da ognuno di essi viene creata una serie di coppia, in numero pari a "numerobalene"; ogni coppia comprende
    # il dato stesso e l'identificativo della balena (viene creata una coppia per ogni coppia possibile di dati
    # e balene). Per ogni dato viene restituita la lista di queste coppie;
    # poiché nella mappatura usiamo la funzione "flatMap", tutte queste liste vengono poi fuse in una
    # lista di coppie unica.
    multiplo = list()
    for balenaconsiderata in range(numerobalene):
        multiplo.append((balenaconsiderata, dato))
    return multiplo


def centratore(dato, listacentroidi, idbalena):
    # Questa funzione raccoglie i singoli dati, processati dalla funzione "dipanatore", e restituisce
    # il centroide di una specifica balena che è loro più vicino e la rispettiva distanza tra i due.
    # La funzione "dipanatore" permette di calcolare queste cose per ogni singola balena.
    # L'esecuzione inizia:
    # 1) Impostando il primo centroide della balena come quello migliore, e calcolando
    # la rispettiva distanza euclidea dal dato;
    # 2) Dopo di che la distanza euclidea dal dato è calcolata
    # per tutti i centroidi, e ogni volta che viene trovata una distanza minore di quella attualmente
    # considerata migliore, viene sostituita da quella appena calcolata (lo scopo è trovare il centroide
    # con la minore distanza possibile).
    # 3) Una volta che ciò è stato applicato a ogni centroide, viene
    # creata una chiave per il dato che registri l'identificativo della balena e del centroide che si
    # è trovato essere il migliore.
    # 4) A questa chiave viene abbinata la distanza corrispondente e un valore
    # "1", che più tardi per permettere, durante la fase di riduzione, di calcolare la distanza intracluster media.
    centroidiattuali = listacentroidi
    distanzaminima = distanzaeuclidea(dato[1], centroidiattuali[0])
    centroideminimo = 0
    for centroide3 in centroidiattuali:
        if distanzaeuclidea(dato[1], centroide3) < distanzaminima:
            distanzaminima = distanzaeuclidea(dato[1], centroide3)
            centroideminimo = centroidiattuali.index(centroide3)
    nuovachiave = (idbalena, centroideminimo)
    return (nuovachiave, (distanzaminima, 1))


def aggiornabalene(balenainesame, indicecasuale):
    # La funzione seguente cerca (la considero uno dei possibili punti deboli del codice attuale)
    # di implementare l'ottimizzazione a balena classica. Di seguito l'algoritmo è spiegato e
    # accompagnato alle diverse parti della funzione.
    # 1.1) Inizializza prendendo la balena in esame e quella che è stata trovata essere la migliore
    # durante la fase di mappatura. Se la balena in esame è uguale a quella migliore, tutto l'aggiornamento
    # viene saltato. Dalla balena migliore viene estratta la lista dei centroidi.
    # 1.2) Genera quattro numeri: r sarà un numero casuale tra 0 e 1; a sarà inizialmente pari a 2
    # e verrà ridotto linearmente a ogni iterazione fino ad arrivare a 0; A sarà pari a 2*a*r-a;
    # C sarà pari al doppio di r.
    # 1.3) Genera un numero casuale tra 0 e 1; vai al passo 2 se è minore di 0.5 e al passo 3
    # se è maggiore o uguale.
    balenamigliore = balenacandidata
    if balenainesame[1] == balenamigliore:
        return balenainesame
    else:
        centroidimigliori = balenamigliore
        r = random.uniform(0, 1)
        a = 2-2*iterazione/iterazioni
        A = 2*a*r-a
        C = 2*r
        spartiacque = random.uniform(0, 1)
        if spartiacque < 0.5:
            # 2) Se lo spartiacque è minore di 0,5 la tecnica di aggiornamento delle posizioni scelta
            # è quella della spiralizzazione.
            # 2.1) Calcoliamo la distanza tra la balena in esame e quella migliore. Poiché non è immediatamente
            # chiaro come calcolare la distanza tra due insiemi di vettori, in questo codice si è proceduto come
            # segue: si calcola la distanza euclidea delle coppie di centroidi di entrambe le balene (quindi se
            # una balena ha centroidi (x1,x2,...xn) e l'altra (y1,y2,...yn), si calcolano le distanze tra
            # (x1,y1)...(xn,yn)) e ognuna viene divisa per un fattore di correzione pari alla radice quadrata
            # del numero di elementi. Ne esce un vettore con un numero reale per ogni centroide.
            # 2.2) Viene inizializzata una variabile "formaspirale", il cui valore è stato scelto all'avvio del
            # codice e un numero "l" compreso tra -1 e 1.
            # 2.3) I centroidi della balena in esame sono sostituiti. Per calcolare quelli nuovi, vengono presi
            # i centroidi della balena migliore, e a ognuno dei loro elementi è applicata l'equazione
            # X=Xb+cos(2pi*l)*D*e^bl,
            # dove X è un valore del centroide della balena in esame, Xb è un corrispondente valore del centroide
            # della balena migliore, D la distanza calcolata al punto 2.1 per il centroide in esame
            # e b la forma della spirale.
            # 2.4) I nuovi centroidi sono salvati nella variabile "nuovabalena", che verrà restituita
            # al termine della funzione.
            distanzedamigliore = distanzatrabalene(balenainesame[1], centroidimigliori)
            formaspirale = b
            elle = random.uniform(0, 2)-1
            nuovicentroidi = list()
            for centroide4 in range(len(centroidimigliori)):
                nuovocentroide = list()
                print(centroidimigliori[centroide4])
                print(distanzedamigliore)
                for elemento in range(len(centroidimigliori[centroide4])):
                    nuovocentroide.append(centroidimigliori[centroide4][elemento]+math.cos(2*math.pi*elle) *
                                          distanzedamigliore[centroide4]*math.exp(formaspirale*elle))
                nuovicentroidi.append(nuovocentroide)
            print("\n L="+str(elle))
            print("D="+str(distanzedamigliore))
            nuovabalena = (balenainesame[0], nuovicentroidi)
        else:
            # 3) È stata scartata la spiralizzazione. Adesso, se il valore assoluto di A è minore di 1, vai
            # al punto 4; se è maggiore o uguale, vai al punto 5.
            if abs(A) < 1:
                # 4) La tecnica di aggiornamento scelta è l'accerchiamento, che ha il seguente funzionamento:
                # 4.1) Viene calcolata la distanza tra la balena in esame e quella migliore; il funzionamento
                # di questo passaggio è identico a quello del passaggio 2.1 sopra.
                # 4.2) Tutti gli elementi di tutti i centroidi della balena migliore sono moltiplicati per C.
                # 4.3) Anche qui i centroidi della balena in esame sono sostituiti. Nello specifico, ogni elemento
                # di ogni centroide della balena in esame viene trasformato secondo l'equazione:
                # X=CXb-AD
                # dove X è di nuovo un valore del centroide della balena in esame, CXb è un corrispondente
                # valore del centroide della balena migliore modificato secondo il punto 4.2 e D è la distanza
                # calcolata al punto 4.1 per il centroide in esame.
                # 4.4) Anche qui i nuovi centroidi sono salvati nella variabile "nuovabalena".
                distanza = distanzatrabalene(balenainesame[1], centroidimigliori)
                migliorebalenaponderata = amplificabalena(centroidimigliori, C)
                nuovicentroidi = esplora(migliorebalenaponderata, distanza, A)
                print("C="+str(C))
                print("DA="+str(distanza))
                nuovabalena = (balenainesame[0], nuovicentroidi)
            else:
                # 5) La tecnica di aggiornamento scelta è l'esplorazione, che procede così:
                # 5.1) Viene scelta una balena casualmente tra tutte le balene, e ne sono
                # estratti i centroidi. Per vedere come è estratta la balena casuale, vai al codice
                # della fase di riduzione, nel ciclo for che esegue l'algoritmo in fondo.
                # 5.2) Viene nuovamente calcolata la distanza tra la balena casuale e quella
                # in esame, come al punto 2.1.
                # 5.3) Le posizioni della balena casuale sono moltiplicate per C, come al punto 4.2.
                # 5.4) I centroidi della balena in esame sono sostituiti, secondo la stessa
                # equazione del punto 4.3.
                # 5.5) Ancora una volta i nuovi centroidi sono salvati nella variabile "nuovabalena".
                balenacasuale = balenedatorneo[f"Posto {indicecasuale}"]
                distanza = distanzatrabalene(balenainesame[1], balenacasuale)
                balenacasualeponderata = amplificabalena(balenacasuale, C)
                nuovicentroidi = esplora(balenacasualeponderata, distanza, A)
                print("C="+str(C))
                print("DA="+str(distanza))
                nuovabalena = (balenainesame[0], nuovicentroidi)
        # 6) Ottenuti i centroidi aggiornati, verifichiamo che i loro valori ricadano tutti
        # nell'intervallo che abbiamo impostato come accettabile scegliendo i valori
        # di minimo e massimo all'avvio del codice. Qualora qualsiasi valore sfori dall'intervallo,
        # lo sostituiamo col valore legale più vicino possibile.
        # 7) Restituiamo finalmente i centroidi nuovi.
        sconfinato = False
        for centroide5 in range(len(nuovabalena[1])):
            sconfinamenti = 0
            for elemento in range(len(nuovabalena[1][centroide5])):
                if nuovabalena[1][centroide5][elemento] > campomassimo:
                    nuovabalena[1][centroide5][elemento] = campomassimo
                    sconfinamenti = sconfinamenti+1
                if nuovabalena[1][centroide5][elemento] < campominimo:
                    nuovabalena[1][centroide5][elemento] = campominimo
                    sconfinamenti = sconfinamenti+1
            if sconfinamenti > 4:
                sconfinato = True
        if sconfinato:
            print("UN CENTROIDE HA SCONFINATO COMPLETAMENTE!")
            print("La balena migliore era:")
            print(centroidimigliori)
            print("E stavo modificando questa:")
            print(balenainesame[1])
        return nuovabalena


def ordinalista(lista):
    # Questa funzione serve a completare la preprocessazione del dataset. In particolare,
    # una volta effettuate tutte le altre trasformazioni, a ogni utente è assegnata una lista di
    # coppie, ognuna delle quali rappresenta la media del suo voto ai film di un particolare genere,
    # rappresentato con un numero. La funzione trasforma questa lista di coppie in una
    # lista di tanti numeri quanti i generi possibili; in particolare, il numero in posizione X è pari
    # alla media dei voti dei film col genere numero X. Se un certo genere non è associato a nessuno dei
    # film guardati dall'utente, alla sua posizione corrispondente è impostato un valore predefinito di zero.
    nuovalista = list()
    for posto in range(numeroelementi):
        nuovalista.append(0)
    for elemento in lista:
        nuovalista[elemento[0]] = elemento[1]
    return nuovalista


def assegnabalenacasuale(assegnanda):
    # Questa funzione assegna a tutte le balene un numero casuale, che rappresenta la balena
    # scelta casualmente che sarà eventualmente usata nella fase di esplorazione dell'aggiornamento.
    # In particolare, è scelto un numero tra 0 e 9 con selezione a torneo, dove la probabilità
    # che sia scelto 0 (la balena migliore) è impostata all'avvio del codice; finché l'estrazione
    # fallisce o restituisce la stessa balena a cui andrebbe associata la balena casuale, viene
    # ripetuta. È restituita una lista con la balena e un indice.
    probabili = list()
    possibili = list()
    if torneo == 1:
        estratta = 0
    else:
        for balena1 in range(len(vigorebalene)):
            possibili.append(balena1)
            probabili.append(torneo * ((1 - torneo) ** balena1))
        possibili.append(-1)
        probabili.append(1 - sum(probabili))
        estratta = numpy.random.choice(possibili, 1, p=probabili)[0]
        while estratta == assegnanda[0] or estratta == -1:
            estratta = numpy.random.choice(possibili, 1, p=probabili)[0]
    return [assegnanda, estratta]


def dipanageneri(film):
    # Questa funzione trasforma i dati, costituiti dai film abbinati ai loro generi, e ne crea tante
    # coppie (film, genere). La stringa che indica i generi viene spezzata nelle sue componenti, e poi
    # ogni genere viene sostituito con un numero specifico. La funzione restituisce quindi delle coppie
    # dove il primo elemento è il film e il secondo elemento è l'identificativo del genere.
    # NOTA BENE: per semplificare l'esecuzione e permettere all'algoritmo di restituire risultati soddisfacenti
    # pur utilizzando meno balene, i 18 generi indicati nel dataset sono stati raggruppati in 5; inoltre,
    # poiché i 399 primi film, estratti dal dataset durante la sua scrematura attuata per rendere la mole
    # di dati più leggera per il computer, non sembrano avere in nessun caso il tag "no genres listed",
    # questo è stato ignorato e non viene considerato per la preprocessazione.
    coppie = list()
    generi = film[1].split("|")
    for genere in generi:
        if genere == "Action" or genere == "Adventure" or genere == "Western" or genere == "War":
            coppie.append((film[0], 0))
        if genere == "Animation" or genere == "Children's" or genere == "Fantasy" or genere == "Musical":
            coppie.append((film[0], 1))
        if genere == "Comedy" or genere == "Drama" or genere == "Romance":
            coppie.append((film[0], 2))
        if genere == "Documentary" or genere == "Sci-Fi":
            coppie.append((film[0], 3))
        if genere == "Horror" or genere == "Crime" or genere == "Film-Noir" or genere == "Mystery" or genere == "Thriller":
            coppie.append((film[0], 4))
        # Quest'etichetta non sembra comparire in nessuno dei primi 399 film a cui il dataset è ristretto.
        # if genere == "(no genres listed)":
        #     coppie.append((film[0], 18))
    return coppie


def dipanautenti(utente2, centroidiottimi):
    # Questa funzione viene usata alla fine dell'aggiornamento delle balene;
    # serve a creare un oggetto che contiene il prodotto cartesiano degli utenti
    # per i centroidi ottimi trovati col MR-TWOA. Poiché usiamo la trasformazione
    # "flatMap", il risultato sarà una lista di oggetti del tipo:
    # ((numero dell'utente, preferenze dell'utente), (numero del centroide, posizione del centroide)).
    dipanati = list()
    for centroide6 in centroidiottimi:
        dipanati.append((utente2, centroide6))
    return dipanati


def centrautente(utente1):
    # Questa funzione prende un oggetto che associa all'identificativo di un utente
    # una lista che contiene la distanza da tutti i centroidi ottimi, e legge le loro
    # distanze dall'utente scegliendo quella minore; viene restituita la coppia con
    # l'identificativo dell'utente e il numero del centroide più vicino.
    centroidemigliore = (0, (numeroelementi*(campomassimo-campominimo)**2)**0.5)
    for distanza in utente1[1]:
        if distanza[1] < centroidemigliore[1]:
            centroidemigliore = distanza
    return (utente1[0], centroidemigliore[0])


def connettineo4j(username, password):
    # Questa funzione apre il database di Neo4J che servirà per mostrare l'output.
    url = "bolt://localhost:7687"
    driver = GraphDatabase.driver(url, auth=basic_auth(user=username, password=password))
    session = driver.session(database="neo4j")
    return session


def inserisci_utente(utente_id):
    # Questa funzione ordina a Neo4J di creare un nodo di tipo utente con in attributo un certo ID.
    inserisci_utente_istruzione = f'MERGE (n: UTENTE {{id_utente: \"{utente_id}\"}})'
    sessione.run(inserisci_utente_istruzione)


def inserisci_centroide(centroide_id, listavoti):
    # Questa funzione ordina Neo4J di creare un nodo di tipo centroide con in attributo un certo ID e
    # inserendo le sue coordinate come un altro attributo.
    inserisci_centroide_istruzione = f'MERGE (:CENTROIDE {{id_centroide: \"{centroide_id}\", voti_medi: \"{listavoti}\
    "}})'
    sessione.run(inserisci_centroide_istruzione)


def inserisci_genere(genere_id, nome_genere):
    # Questa funzione ordina a Neo4J di creare un nodo di tipo genere con un certo ID.
    inserisci_genere_istruzione = f'MERGE (:GENERE {{id_genere: \"{genere_id}\", nome_genere: \"{nome_genere}\"}})'
    sessione.run(inserisci_genere_istruzione)


def appartenenza(utente_id, centroide_id, distanza_utente):
    appartenenza_istruzione = (f"MATCH (u:UTENTE{{id_utente: \"{utente_id}\"}})," +
                              f" (c:CENTROIDE{{id_centroide:\"{centroide_id}\"}}) create (u)-[:APPARTENENZA]->(c)")
    sessione.run(appartenenza_istruzione)


def valutazionemedia(genere_id, centroide_id, voto):
    valutazionemedia_istruzione = (f"MATCH (g: GENERE {{id_genere: \"{genere_id}\" }}), (c: CENTROIDE" +
                                  f" {{id_centroide: \"{centroide_id}\" }}) create (g)-[:VALUTAZIONE" +
                                  f" {{votomedio: \"{voto}\" }}]->(c)")
    sessione.run(valutazionemedia_istruzione)


# Per sicurezza, stabiliamo la connessione a Neo4J immediatamente, prima di fare altro.
sessione = connettineo4j('neo4j', '12345678')

# Queste righe servono soltanto a creare l'interfaccia in Tkinter che permette di impostare
# a piacere i parametri non prefissati che l'algoritmo usa. NON HANNO PROPRIAMENTE EFFETTO
# SULL'ALGORITMO; i campi "value" delle funzioni "StringVar" e "IntVar" semplicemente
# indicano i valori predefiniti da utilizzare se non ne viene scelto uno diverso.
# Anche se il comando "mainloop" impedisce l'esecuzione del codice successivo ad esso,
# NON ELIMINARLO; la finestra viene chiusa quando è premuto il pulsante che
# dà avvio alla funzione "impostatore", che contiene al suo interno la funzione base.destroy(),
# che appunto distrugge la finestra e dà via libera all'esecuzione del codice successivo.
base = tk.Tk()
minimo = tk.StringVar(value="0")
massimo = tk.StringVar(value="5")
elementi = tk.IntVar(value=5)
centroidi = tk.IntVar(value=3)
processori = tk.IntVar(value=3)
forma = tk.StringVar(value="0.1")
volte = tk.IntVar(value=1)
balene = tk.IntVar(value=5000)
selezionatore = tk.StringVar(value="0.8")
istruzione = tk.Label(base, text="Imposta i seguenti parametri:")
indicacampo1 = tk.Label(base, text="Minimi possibili valori dei dati (sconsigliato):")
indicacampo2 = tk.Label(base, text="Massimi possibili valori dei dati (sconsigliato):")
indicacampo3 = tk.Label(base, text="Numero di dimensioni di ciascun dato (sconsigliato):")
indicacampo4 = tk.Label(base, text="Numero di centroidi da individuare:")
indicacampo5 = tk.Label(base, text="Numero di processori da utilizzare (scrivi 0 per usarli tutti):")
indicacampo6 = tk.Label(base, text="Coefficiente da usare durante la spiralizzazione:")
indicacampo7 = tk.Label(base, text="Numero di iterazioni da compiere:")
indicacampo8 = tk.Label(base, text="Numero di balene da utilizzare:")
indicacampo9 = tk.Label(base, text="Probabilità di estrarre la migliore balena nella selezione a torneo:")
note = tk.Label(base, text="NOTE: \n 1) Poiché il dataset è grande, se il computer ha troppi processi in background" +
" potrebbe andare in timeout. \n Accertati che il computer sia pronto scorrendo il codice; se lo scorrimento è fluido" +
" il programma dovrebbe \n procedere normalmente, se invece il cursore o la tastiera laggano potrebbe andare " +
"in timeout.\n 2) Impostare \"0\" nel campo dei processori o aumentare le balene rende più probabile il timeout. \n" +
"Per essere completamente sicuro, può convenirti impostarne soltanto 3." +
" 3) Un'iterazione con 4 processori richiede circa 7 minuti. \n 4) Se il programma va in timeout, aspetta almeno 5 minuti prima di" +
"rieseguirlo.\n 5) L'accorpamento è nelle seguenti suddivisioni: (Action, Adventure, Western, War);\n (Documentary, " +
"Sci-Fi); (Comedy, Drama, Romance); (Animation, Children's, Fantasy, Musical);\n (Horror, Crime, Mystery, Film-Noir" +
",Thriller). 6) Non è noto quale sia il numero ottimo di balene,\n ma è sicuramente maggiore della lunghezza del range" +
"di valori (qui 5) elevato per il numero di elementi\n per ogni centroide. Aumentare le balene rende più probabile che" +
" l'algoritmo funzioni correttamente e sia\n affidabile; se l'aumento è troppo dispendioso, è prudente aumentare le" +
" iterazioni e diminuire\n il coefficiente di spiralizzazione, che dovrebbe assumere valori alti solo quando" +
" le balene sono sufficienti;\n altrimenti, un suo valore alto permette di ridurre le iterazioni." +
"\n \n IMPORTANTISSIMO: le due circostanze più comuni in cui nonostante gli accorgimenti si verifica un " +
"timeout\n è se è il programma viene avviato troppo presto dopo l'apertura di PyCharm o se viene disturbato durante l'" +
"\nesecuzione del primo join, che avviene allo stadio 0. ATTENDI QUALCHE MINUTO DOPO L'APERTURA DI PYCHARM PRIMA\n DI E" +
"SEGUIRE E NON TOCCARE NIENTE MENTRE PYSPARK È NELLO STADIO 0; PREFERIBILMENTE, NON SPOSTARE NEMMENO\n IL CURSORE E NON" +
"PREMERE ALCUN TASTO. È prudente astenersene fino alla fine del programma.")
campo1 = tk.Entry(base, textvariable=minimo)
campo2 = tk.Entry(base, textvariable=massimo)
campo3 = tk.Entry(base, textvariable=elementi)
campo4 = tk.Entry(base, textvariable=centroidi)
campo5 = tk.Entry(base, textvariable=processori)
campo6 = tk.Entry(base, textvariable=forma)
campo7 = tk.Entry(base, textvariable=volte)
campo8 = tk.Entry(base, textvariable=balene)
campo9 = tk.Entry(base, textvariable=selezionatore)
pulsante = tk.Button(base, text="Conferma", command=impostatore)
istruzione.grid(row=0, column=0, columnspan=2)
indicacampo1.grid(row=1, column=0)
indicacampo2.grid(row=2, column=0)
indicacampo3.grid(row=3, column=0)
indicacampo4.grid(row=4, column=0)
indicacampo5.grid(row=5, column=0)
indicacampo6.grid(row=6, column=0)
indicacampo7.grid(row=7, column=0)
indicacampo8.grid(row=8, column=0)
indicacampo9.grid(row=9, column=0)
campo1.grid(row=1, column=1)
campo2.grid(row=2, column=1)
campo3.grid(row=3, column=1)
campo4.grid(row=4, column=1)
campo5.grid(row=5, column=1)
campo6.grid(row=6, column=1)
campo7.grid(row=7, column=1)
campo8.grid(row=8, column=1)
campo9.grid(row=9, column=1)
note.grid(row=10, column=0, columnspan=2)
pulsante.grid(row=11, column=0, columnspan=2)
base.mainloop()

# Queste righe inseriscono un cuscinetto di 6 secondi di tempo prima che sia eseguito il codice, e aumentano
# il tempo atteso da Spark prima di terminare il programma prematuratamente se viene eseguito troppo lentamente,
# riducendo la probabilità di un timeout.
time.sleep(6)
configurazione = ps.SparkConf()
configurazione.set(key="spark.sql.broadcastTimeout", value="5y")
configurazione.set(key="spark.executor.heartbeatInterval", value="1d")
configurazione.set(key="spark.network.timeout", value="2d")
configurazione.set(key="spark.network.timeoutInterval", value="2d")
configurazione.set(key="spark.serializer.objectStreamReset", value="500")

# Le seguenti quattro righe prendono il numero di processori scelto all'avvio del codice. Se è stato
# tenuto il valore predefinito "0", viene creato un'istanza di Pyspark che li usa tutti; altrimenti,
# per mezzo di una stringa-f, è chiesto all'istanza di usare il numero di processori indicati.
if numeroprocessori == 0:
    contesto = ps.SparkContext("local[*]", appName="Ottimizzazione a balena in MapReduce", conf=configurazione)
else:
    contesto = ps.SparkContext(f"local[{numeroprocessori}]", appName="Ottimizzazione a balena in MapReduce",
                               conf=configurazione)

# La cache di Spark viene pulita per ridurre ancora di più la possibilità di un timeout.
ps.SQLContext.getOrCreate(contesto).clearCache()

# Stavolta useremo come dataset Movielens, che però andrà preprocessato. Dobbiamo estrarre dai due dataset
# un dato per ogni utente, composto da una chiave che coinciderà col nome dell'utente, e da una lista con
# un elemento per ogni possibile genere dei film; il valore sarà pari alla media dei voti che ha dato
# ai diversi film di quel genere. Ricordiamo che i 18 generi possibili sono:
# * Action
# * Adventure
# * Animation
# * Children's
# * Comedy
# * Crime
# * Documentary
# * Drama
# * Fantasy
# * Film-Noir
# * Horror
# * Musical
# * Mystery
# * Romance
# * Sci-Fi
# * Thriller
# * War
# * Western
# Ecco i passaggi:
# 1) Parte il cronometro.
# 2) Sono importati i due file necessari già parallelizzati.
# 3) I dataset sono preparati alle trasformazioni:
#    3.1) La riga di intestazione della tabella è cancellata.
#    3.2) Le stringhe che compongono le righe dei dataset sono separate secondo virgole,
#         ottenendo dunque due dataset di tre colonne.
#    3.3) Poiché il dataset originale è troppo grande per essere eseguito in locale,
#         scartiamone tutti i dati che si riferiscono a utenti dopo il 299° e film dopo
#         il 399°.
#    3.4) Tutte le stringhe che compongono i dati sono convertite in interi o razionali, tranne
#         per i generi, che sono processati attraverso la funzione "dipanageneri"; poiché usiamo
#         la trasformazione "flatMap", tutti gli insiemi di coppie restituiti dalla funzione
#         sono poi messi assieme in un'unica lista.
# 4) La trasformazione "join" crea da ogni voto di un utente un insieme di dati; ogni nuovo
#    dato dell'insieme mette insieme il film, l'utente, il voto e uno dei generi.
# 5) I dati ottenuti dalla congiunzione sono ritrattati in modo che abbiano in chiave l'identificativo
#    dell'utente e quello del genere; in valore avranno il voto e un valore fantoccio "1", che sarà usato
#    per il calcolo della media.
# 6) Per calcolare la media, i valori di tutti i nuovi dati con la stessa chiave sono elaborati.
#    In particolare, sono restituiti per ogni chiave una coppia con: la somma dei voti per le
#    rilevanze, e la somma dei valori fantocci "1". Successivamente, la somma dei voti è divisa per la somma
#    dei fantocci, che non è altro che il numero di voti che ha contribuito alla somma.
# 7) Dopo di che, viene creato un nuovo dato per ogni utente, con in chiave il suo identificativo e in valore
#    una lista contenente tutte le coppie con l'identificativo del genere e la media calcolata al punto 6.
# 8) Per ottenere il dato finale, questi dati sono passati attraverso la funzione "ordinalista".
tempoiniziale = time.time()
dgeneribleah = contesto.textFile("movies.csv")
dvotibleah = contesto.textFile("ratings.csv")
dgeneririnfusi = (dgeneribleah.filter(lambda x: "genres" not in x).map(lambda x: x.split(","))
                  .filter(lambda x: int(x[0]) < 400))
dgeneri = dgeneririnfusi.map(lambda x: (int(x[0]), x[2])).flatMap(lambda x: dipanageneri(x))
dvoti = (dvotibleah.filter(lambda x: "rating" not in x).map(lambda x: x.split(","))
         .filter(lambda x: int(x[1]) < 400).filter(lambda x: int(x[0]) < 300))
dfilmperutente = dvoti.map(lambda x: (int(x[1]), (int(x[0]), float(x[2]))))
dfilmuniti = dfilmperutente.join(dgeneri)
dfilmcongeneri = dfilmuniti.map(lambda x: ((x[1][0][0], x[1][1]), (x[1][0][1], 1)))
dutentepergenerisommati = dfilmcongeneri.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))
dutentepergeneri = dutentepergenerisommati.map(lambda x: (x[0][0], (x[0][1], x[1][0]/x[1][1])))
dutentetuttigeneri = dutentepergeneri.groupByKey()
ddataset = dutentetuttigeneri.map(lambda x: (x[0], ordinalista(x[1])))

# Il seguente comando inizializza la prima iterazione,
# dicendo che è la numero 0.
iterazione = 0

# Le seguenti righe creano le balene. Viene prima creata una lista di balene vuote con cardinalità
# pari al "numerobalene" scelto all'avvio del codice, costituita solo dai loro identificativi
# (pari a numeri interi tra 0 e "numerobalene"), che sono poi parallelizzate; è poi applicata loro
# una mappatura che trasforma ognuno di quei numeri in una coppia (identificativo, centroidi),
# dove i centroidi sono creati per mezzo della funzione "creabalena". Per facilitare successivamente
# la riduzione, è creato in anticipo un dizionario che conterrà le balene migliori da usare nella
# selezione a torneo.
balenevuote = list()
for balena in range(numerobalene):
    balenevuote.append(balena)
dbalenevuote = contesto.parallelize(balenevuote)
dbalene = dbalenevuote.map(lambda x: (x, creabalena()))
balenedatorneo = {}

# Ora viene applicato l'algoritmo in MapReduce, che viene ripetuto un numero di volte pari al
# "numeroiterazioni" impostato all'avvio del codice.
while iterazione < iterazioni:
    # Il dataset, e le balene, sono già parallelizzati; la mappatura restituisce per ogni dato coppie del tipo:
    # ((centroide più vicino al dato, balena a cui appartiene il centroide), distanza tra dato e centroide).
    # 1) Passiamo il dataset attraverso la funzione "dipanatore", per permettere il punto 2.
    ddatasetconbalene = ddataset.flatMap(lambda x: dipanatore(x))
    # 2) Con questo "join", creiamo un nuovo dato per ogni coppia possibile di dati e balene.
    ddatasetcompleto = ddatasetconbalene.join(dbalene)
    # 3) Passiamo ora il dataset congiunto attraverso la funzione "centratore", per terminare la mappatura.
    dmappe = ddatasetcompleto.map(lambda x: centratore(x[1][0], x[1][1], x[0]))
    # 4) Iniziamo la riduzione calcolando per ogni centroide la distanza intracluster media: per farlo,
    #    riduciamo secondo chiave, sommando tra loro le distanze di tutte le terne ottenute
    #    dalla funzione "centratore" che abbiano la stessa chiave, e anche i vari indici "1";
    #    ci ritroveremo con terne contenenti la chiave di ogni centroide, la distanza totale accumulata dal
    #    centroide e il numero di dati che hanno contribuito alla distanza del centroide.
    #    Applicando un'altra funzione map trasformiamo queste terne in coppie
    #    (chiave, distanza/numero di dati), ossia (chiave, distanza media).
    dintraclustertotale = dmappe.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))
    dintraclustermedia = dintraclustertotale.map(lambda x: (x[0], x[1][0]/x[1][1]))
    # 5) Dunque, sommiamo le distanze accumulate da tutti i centroidi per ciascuna balena:
    #    trasformiamo le coppie ottenute precedentemente togliendo l'identificativo del centroide,
    #    e poi sommiamo tutte le distanza usando reduceByKey, dove la chiave è l'identificativo
    #    della balena; con un'ultima mappatura la trasformiamo in una media.
    #    Estraiamo dalle coppie parallelizzate la balena con la distanza minore.
    dintraclustermediapiatta = dintraclustermedia.map(lambda x: (x[0][0], (x[1], 1)))
    dvigorebalenetotale = dintraclustermediapiatta.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))
    dvigorebalene = dvigorebalenetotale.map(lambda x: (x[1][0]/x[1][1], x[0]))
    migliorbalena = dvigorebalene.min(lambda x: x[0])
    # 6) Ordiniamo le balene in base alle loro distanze ottenute, e deparallelizziamo le prime 10.
    dmiglioribalene = dvigorebalene.sortByKey(ascending=True)
    vigorebalene = dmiglioribalene.take(10)
    # 7) Ora riempiamo il dizionario con i centroidi di ognuna delle balene deparallelizzate,
    #    partendo dalla migliore e arrivando a quella al decimo posto.
    for balena in range(len(vigorebalene)):
        balenedatorneo[f"Posto {balena}"] = dbalene.lookup(vigorebalene[balena][1])[0]
    # 8) Deparallelizziamo dalle balene quella che è stata scelta come miglior balena
    #    per usarla durante l'aggiornamento.
    # 9) Associamo a ogni balena, per mezzo della funzione "assegnabalenacasuale", un indice,
    #    che rappresenterà la balena da estrarre dal dizionario "balenedatorneo" in un'eventuale
    #    fase di esplorazione come balena casuale.
    balenacandidata = dbalene.lookup(migliorbalena[1])[0]
    dcasualizzatore = dbalene.map(lambda x: assegnabalenacasuale(x))
    # 10) A questo punto possiamo passare le balene per "aggiornabalene" ed effettuare l'ottimizzazione
    #     a balena con selezione a torneo; finito questo, indichiamo che un'iterazione è andata a buon fine.
    #     Poiché l'oggetto "dbalene" viene qui sostituito, verranno usate le balene aggiornate
    #     nell'iterazione successiva.
    dbalene = dcasualizzatore.map(lambda x: aggiornabalene(x[0], x[1]))
    iterazione = iterazione+1

# Queste ultime righe eseguono la mappatura un'ultima volta per poter conoscere la balena migliore.
ddatasetconbalene = ddataset.flatMap(lambda x: dipanatore(x))
ddatasetcompleto = ddatasetconbalene.join(dbalene)
dmappe = ddatasetcompleto.map(lambda x: centratore(x[1][0], x[1][1], x[0]))
dintraclustertotale = dmappe.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))
dintraclustermedia = dintraclustertotale.map(lambda x: (x[0], x[1][0]/x[1][1]))
dintraclustermediapiatta = dintraclustermedia.map(lambda x: (x[0][0], (x[1], 1)))
dvigorebalenetotale = dintraclustermediapiatta.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))
dvigorebalene = dvigorebalenetotale.map(lambda x: (x[1][0]/x[1][1], x[0]))
migliorbalena = dvigorebalene.min(lambda x: x[0])

# Una volta finite le iterazioni e trovata la balena vincitrice, il cronometro viene fermato, e
# i centroidi vincitori stampati a schermo, dopo avergli assegnato un identificativo numerico.
centroidivincenti = dbalene.lookup(migliorbalena[1])[0]
for posizione in range(len(centroidivincenti)):
    centroidivincenti[posizione] = (posizione, centroidivincenti[posizione])
for centroide in centroidivincenti:
    print(centroide)

# A questo punto gli utenti sono dipanati, ossia scomposti in tante coppie (utente, centroide ottimo), una
# per ogni combinazione possibile di utente e centroide; queste sono poi trasformate per associare a ognuna
# la distanza tra l'utente e il centroide. Tutte queste distanze vengono poi raggruppate in uno stesso oggetto
# per ciascun utente, e poi la funzione "centrautente" seleziona la distanza minore e quindi il centroide più
# vicino all'utente.
dutentidipanati = ddataset.flatMap(lambda x: dipanautenti(x, centroidivincenti))
dutenticondistanze = dutentidipanati.map(lambda x: (x[0][0], (x[1][0], distanzaeuclidea(x[0][1], x[1][1]))))
dutentituttedistanze = dutenticondistanze.groupByKey()
dcentroidiutenti = dutentituttedistanze.map(lambda x: centrautente(x))
centroidiutenti = dcentroidiutenti.collect()
for utente in centroidiutenti:
    print(utente)

# Creiamo un attimo una lista con gli ipergeneri (le suddivisioni dei generi operate):
nomigeneri = ["Action/Adventure/Western/War", "Animation/Children's/Fantasy/Musical",
              "Comedy/Drama/Romance", "Documentary/Sci-Fi", "Horror/Crime/Film-Noir/Mystery/Thriller"]

# Ora ordiniamo a Neo4J di creare:
# 1) I nodi di tutti gli utenti col loro ID;
# 2) I nodi dei raggruppamenti di generi, coi generi contenuti;
# 3) I nodi dei centroidi, con un ID e le loro coordinate;
# 4) Gli archi uscenti dagli utenti ed entranti nei centroidi a cui sono più vicini;
# 5) Gli archi uscenti dai centroidi ed entranti in ogni ipergenere, che specificano la valutazione
#    data a quell'ipergenere da chi appartiene a quel centroide.

for centroide in centroidivincenti:
    inserisci_centroide(centroide[0], centroide[1])

for utente in centroidiutenti:
    inserisci_utente(utente[0])

for identificativo in range(5):
    inserisci_genere(identificativo, nomigeneri[identificativo])

for utente in centroidiutenti:
    appartenenza(utente[0], utente[1])

for centroide in centroidivincenti:
    for genere in range(5):
        valutazionemedia(genere, centroide[0], centroide[1][genere])

# Queste ultime righe, infine, creano la finestra che mostra il tempo totale di esecuzione dell'algoritmo.
tempofinale = time.time()
tempoimpiegato = tempofinale-tempoiniziale
vetrina = tk.Tk()
cronometro = tk.Label(vetrina, text=f"L'algoritmo è stato eseguito in {tempoimpiegato} secondi. \n I centroidi "
                                    + "sono stati stampati a schermo.")
cronometro.grid(row=0, column=0)
vetrina.mainloop()
