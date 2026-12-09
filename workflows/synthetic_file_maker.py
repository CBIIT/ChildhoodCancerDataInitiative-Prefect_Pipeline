#!/usr/bin/env python3
"""Prefect flow: generate N text files of random-length Lorem Ipsum in a local
folder, then upload that folder to S3 as the final step:

    s3://<bucket>/<runner>/generated_files_<file_size>_<timestamp>/file_000001.txt
"""

import random
from pathlib import Path
import time
from prefect import flow, task, get_run_logger
from prefect.runtime import flow_run
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import math
from typing import Literal, Optional
from src.utils import (
    get_time,
    folder_ul,
    set_s3_resource
)

MIN_WORDS = 10
MAX_WORDS = 5000

LOREM_IPSUM = """
Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor
incididunt ut labore et dolore magna aliqua. Pulvinar eget dolores do
consectetur provident. Optio pulvinar tincidunt mauris assumenda nam impedit.
Adipisci at dignissimos dolore laudantium neque.

Deleniti possimus nunc phasellus mauris illum distinctio interdum morbi eius
repellendus suspendisse ab quas. Impedit excepteur eius convallis dignissimos
vero quasi ex augue at fermentum atque expedita sint excepturi neque ea. Ipsam
massa blanditiis voluptas ultrices faucibus arcu minim elit scelerisque nobis
nisi tempore sunt explicabo molestie cursus. Odio dolor quia eligendi voluptatum
arcu.

Fermentum eius ipsa nostrud sed facere corrupti. Exercitationem dicta officia
eaque phasellus, ut orci numquam aperiam nesciunt nostrud. Ipsum fermentum
egestas volutpat ultrices nostrum pariatur minima. Ornare etiam similique qui
quidem amet dolor risus adipiscing. Esse gravida eaque animi dignissim ullam vel
molestiae, tempor possimus esse dignissim occaecat lacus fugit tempore ullamco
nulla.

Purus minus massa ea quae mollitia imperdiet tortor mollitia. Explicabo
distinctio consectetur lectus laborum at quam aliquid sunt, aute convallis
nobis. Natus animi feugiat fermentum natus irure magnam ducimus viverra, minim
sunt vel. Orci tempore massa quaerat eaque qui nulla. Aute elit incididunt
corporis ipsa a veritatis posuere tempor posuere ea.

Ullam aut suspendisse nobis, enim similique nostrum laudantium nesciunt deleniti
convallis facilisi quasi corrupti. Et laboris accusamus aute unde, explicabo
tempor voluptatum scelerisque rem erat doloremque amet doloremque tempor.
Proident laboriosam reprehenderit ante voluptate quas magni. Cillum cillum
occaecati iure velit maxime cras ea magnam tellus nesciunt impedit vestibulum
dignissim unde mattis quam pretium. Error gravida vulputate officia nunc
facilisi incidunt totam libero inventore beatae dolorum do, animi ex accusantium
morbi.

Aperiam porro non anim dolor ante. Sunt eu aperiam leo dolorem eius. Laboriosam
dignissim mattis commodi praesentium ut tempora molestias molestie iure, dolores
quisquam iure rem iaculis curabitur. Impedit id irure suscipit pretium aliquip,
omnis occaecat voluptatem numquam auctor. Sunt aut dolorum cursus curabitur
massa interdum consectetur impedit cupidatat eius ipsum dolorum tellus ultrices
architecto integer rem.

Aliquid nunc mattis sequi accumsan viverra at. Sit dolorem cras iaculis
laboriosam labore dignissim suscipit gravida tristique anim cras fermentum a
voluptatum fuga ea unde. Elementum impedit perspiciatis vero, proident vulputate
quisquam minima odio possimus laboriosam convallis curabitur. Provident mattis
anim quae esse amet aliquid mollitia iusto laoreet ullamcorper sollicitudin
magnam corporis amet. Sit cupiditate ante natus ante omnis sunt. Harum beatae
vel tempus molestiae dolorum mollit natus aliqua. Arcu illum occaecati mollitia
modi lorem esse ut, duis diam officia possimus esse doloremque ea. Esse unde
quaerat ut aperiam, ac ipsam nisl modi auctor aperiam massa dignissim.

Tempora dolores facilis eiusmod corporis incidunt sed. Placeat eos nibh
voluptatem voluptatum rem occaecat magnam ac odit rerum minim enim urna. Ea
autem tempus aut purus minim convallis egestas. Neque dicta possimus excepteur
diam ornare nostrud sollicitudin ea laudantium. Ducimus tristique turpis sint
aliquip at nostrud impedit scelerisque eget aliquam a eum. Voluptate ea corrupti
pulvinar, integer minim placeat imperdiet minus ac aute architecto vel tempore
pariatur tristique.

Minim consequatur in cillum aliqua erat facere, totam urna quod viverra sunt
aliqua totam expedita. Augue exercitationem quis minus tempore tellus iaculis
voluptas nisi quae convallis ultrices urna dolorem suscipit corrupti. Cumque
tempora id ad cumque provident ultrices eum quisquam urna id ratione officia
suscipit provident, repellendus dolorum eaque. Fermentum tellus aenean soluta
iste distinctio deserunt. Exercitation erat risus quod tellus dolor do ad
occaecati cursus gravida eu eius. Eius exercitation nulla lectus gravida optio
voluptatem similique massa eu varius adipisci autem tempor viverra duis cumque
mollit.

Aut natus incididunt excepturi pretium quisque. Incididunt nesciunt voluptatem
lectus autem feugiat totam molestie curabitur dui aliquam. Lorem ultrices rem
massa ornare posuere. Provident officia deleniti facere in ante velit odit,
ullamcorper eu nisl esse odio sit blanditiis posuere totam. Iaculis etiam harum
perspiciatis elit minim cillum cursus illum odit varius fermentum optio quae
tristique cum. Harum maxime sed a eos elementum dicta in quisque mollit.

Et irure integer integer omnis dignissim lectus iure quod totam vero quod
provident, culpa occaecati aspernatur. At rerum veniam quaerat dolorem, omnis
error do rem deleniti consequatur. Nibh sit qui aperiam ipsa, illo tempore non
molestie cursus possimus perspiciatis feugiat. Occaecat pariatur ab tincidunt
quaerat sunt quia tempore. Quis impedit distinctio cumque ratione vero
perspiciatis. Ipsum aliquid minima dolorum ullamco sit blanditiis ipsa commodo,
ratione ipsum odit magnam voluptatum. Tincidunt integer nibh reprehenderit
posuere tincidunt laudantium, imperdiet scelerisque turpis maxime interdum
tortor corporis purus sunt iure inventore. Eget qui quis lorem laboriosam nobis
doloremque eget incidunt architecto porttitor elementum dolorem egestas eum est.

Consequuntur dolore feugiat pellentesque convallis placeat dignissim animi.
Iaculis eu mattis irure illo anim diam sed illum, fuga tristique quia. Soluta
tempora quasi molestie fermentum iusto. Vel exercitationem enim quaerat fuga
sollicitudin.

Quae provident mauris quos neque tortor distinctio laboriosam distinctio
egestas, incididunt laboriosam adipisci fuga. Cras similique irure ullamcorper
cillum voluptatem nisl magni ad turpis fugiat, nam modi odio ad aspernatur
nulla. Aliquid duis fermentum etiam dignissim ipsa etiam ex. Tempora fermentum
eius quaerat veniam scelerisque illum ducimus sed arcu iste accusamus quae
mattis aliquip veniam exercitation do. Vero nunc aliqua quam adipisci veniam
dolorum deserunt sequi accusantium nisl convallis doloremque cillum iure officia
autem modi. Phasellus dui qui facilis cras nesciunt, nesciunt vestibulum quae
possimus autem quis rerum. Mollit ad unde error molestie optio turpis.

Vel possimus deleniti architecto nam pariatur scelerisque nobis dolores, augue
perspiciatis quia. Rem beatae quod voluptatem modi quisquam aliqua excepturi
magni imperdiet, odio facilis ante laudantium numquam. Aut in vero explicabo
nostrud tincidunt scelerisque ipsam porro, convallis incididunt cumque proident.
Nihil rem ullamcorper massa quidem labore irure incididunt rutrum proident.
Eaque et sollicitudin dolores scelerisque ut assumenda eius tempora inventore
dolores quaerat ipsum molestiae nibh. Adipisci laborum sit etiam cupidatat
laboriosam dignissim exercitationem, quos duis excepteur. Tempora eget minima ac
libero velit curabitur aspernatur doloremque posuere iaculis laboris minima quas
doloremque pariatur iure.

Quo accusamus at elit distinctio harum, pellentesque dolores erat odio mollit
facilis iure. Purus maxime eu exercitationem, phasellus ipsa egestas erat
ducimus dolore beatae posuere. Massa veniam quasi pariatur cupiditate cursus
dignissimos pulvinar labore eget praesentium morbi voluptate quas magna natus
eiusmod. Elit dolor explicabo cumque eos accumsan porro magni cillum. Aliquam
voluptas aliquip minim eligendi perspiciatis vel cillum nostrum suspendisse.
Laboris augue tellus accumsan molestias eiusmod iste iusto incidunt excepteur
cupiditate vitae aliquip ducimus varius sunt iusto autem. Laboris aperiam
molestie non ornare, aliquip consequuntur consequuntur repellendus modi velit
eos.

Quasi illo nesciunt natus quo nisi do quidem lorem fermentum inventore turpis
integer enim. Erat molestiae nisi anim nibh vero pulvinar auctor velit, quasi
dicta nobis. Corporis doloremque cum minim architecto corporis a. Inventore
pariatur natus iste eligendi adipiscing dolore elementum placeat, eiusmod
phasellus sunt.

Quisque quo nobis morbi odio ratione ut deleniti impedit autem. Do numquam
consequuntur turpis eaque rutrum consequat aperiam anim cras quo erat natus
quae. Incidunt blanditiis irure pariatur eos phasellus harum vel egestas
laoreet. Laborum incidunt arcu nemo aliqua tempus in provident et neque ducimus
ad at dolor. Morbi veniam accusantium quasi omnis risus eaque molestie, aliqua
quasi quam cum iste libero nunc.

Incididunt nostrud reprehenderit laboris viverra at iste exercitation iaculis
eum et, officia augue soluta corrupti. Odio vel gravida reprehenderit quas
maxime aenean ipsa assumenda esse. Et autem viverra quia harum suscipit leo
rutrum voluptatum a. Suspendisse mattis ipsum id aliquip curabitur, libero
explicabo nisl quam lacus nobis integer quas aliquip diam. Incidunt tempora
perspiciatis laboriosam blanditiis adipisci voluptas non nesciunt quos.

Corporis error minim accumsan minim iaculis at do, vulputate similique ullam
autem ipsum velit beatae numquam sed. Placeat egestas illo sed labore voluptate,
iste dolores ipsa minim consequatur feugiat curabitur ullamcorper. Eget quia quo
sollicitudin illo excepteur ut. Laudantium eaque risus a eiusmod praesentium
enim sequi morbi mollit occaecati laboris, suscipit consequuntur interdum massa
labore excepturi. Ipsa urna et suspendisse curabitur voluptatem perspiciatis
doloremque molestias feugiat dolore soluta.

Purus iure placeat ullam repellendus fermentum feugiat volutpat odio quo risus.
Laborum vestibulum aenean cillum laoreet vitae nam eu. Tellus sint incidunt
auctor magna ullam ipsa. Posuere consequat iaculis suspendisse occaecat viverra.

Iste quisquam viverra ea ex nisl pellentesque. Nunc arcu sollicitudin eu
sollicitudin omnis soluta magni fermentum veritatis est nobis. Laboriosam tellus
mattis aenean nisi ante dolorem non ornare ullamcorper elementum dolor quae at
incididunt voluptate auctor quas. Integer cras pellentesque enim tristique
adipisci aliquam. Quod amet elit expedita facilisi in consequatur dolores magnam
id modi.

Cum arcu nibh suspendisse fermentum nisi orci doloremque. Ullam mollitia
consequat dolore ipsum nostrum, dui ipsam dui odit ac totam ratione. Mauris
corporis aperiam integer vel excepturi voluptatum morbi enim nostrum, vestibulum
impedit pariatur ducimus ipsa sint. Aut dolorem fermentum molestias expedita
molestie elit vulputate phasellus elit accusantium voluptate scelerisque. Ac
modi suscipit ornare quis purus voluptas aliquid ullam nesciunt.

Quidem quos dolor nesciunt ratione exercitationem distinctio nostrud curabitur
nisi. Optio quam posuere qui occaecati orci sequi consectetur nobis atque.
Numquam aliqua error quisque incidunt adipiscing, mollit facere proident commodi
at turpis elit etiam quae illo. Mattis tempor viverra facere magnam laoreet
ullam egestas scelerisque cras dui ullam rutrum vel labore vitae rem elit.
Ratione autem irure vestibulum architecto consequat quam vitae do sunt optio.
Vitae sint ratione minima facere at quo fugit accumsan, ea massa blanditiis.
Omnis ea mollitia fermentum risus nostrum varius facilisi aut omnis dolore iste
ad, nisi tempore vel minus.

Animi nostrud risus ipsum turpis, phasellus eos nunc iaculis autem consectetur
aliquam velit aenean eos vulputate. Tempus massa commodo fuga ipsa facilis
officia veniam purus. Velit mattis illum morbi purus pretium convallis tempore
illo, occaecat auctor sed laboris nihil iaculis varius veniam. Integer integer
veniam dolorem sollicitudin explicabo auctor voluptatem ornare. Mauris totam
voluptate numquam expedita anim fugit eget curabitur vitae blanditiis.

Odio dignissim nulla nostrum natus viverra accusantium. Quisque eum dolores
volutpat cillum quisque. Diam ante scelerisque quasi minim dicta morbi
dignissimos reprehenderit suspendisse dolore eu quidem consequatur quisque. Eget
soluta voluptatem consequatur voluptatum commodi. Ducimus quos cum aute odio
suscipit, ad commodi accumsan expedita quo quisque dolorem morbi. Aliquip cillum
pulvinar illum magna autem purus animi iure interdum. Explicabo leo nam aut
inventore laoreet distinctio velit nihil aliquam pretium quisquam turpis
suscipit occaecati lorem eos ipsam.

Iusto sint gravida imperdiet ornare aut. Porttitor turpis integer aperiam totam
arcu et nesciunt consequatur animi cillum eget nisl. Porttitor etiam fermentum
vulputate natus magnam elit, ipsa laudantium neque in auctor quod phasellus.
Inventore tempus dolor id ex rutrum ipsa gravida illo, pretium atque esse.

Veritatis convallis ornare ultrices iure ante, at scelerisque aspernatur at in.
Commodi minima anim morbi veritatis minus minus eu officia blanditiis id
exercitationem tellus odit varius quaerat impedit suspendisse. Vitae elementum
nemo error exercitationem augue. Laudantium dignissim convallis occaecati labore
do sint aut exercitation sint, minima facilis autem quasi eius. Voluptas qui
rerum nisl nihil omnis, nulla minima ad nesciunt unde occaecati scelerisque
pellentesque. Phasellus quasi error ullamcorper ex exercitation ab cupidatat
suspendisse consequat.

Gravida ante consequat pulvinar nostrud viverra adipisci at quae, magnam
dignissimos faucibus illum ipsa excepteur corporis. Vel molestiae natus
aspernatur tempore aliquip convallis corporis quam nisi aliquid omnis arcu
egestas integer odio impedit laboriosam. Egestas dignissimos quam leo autem
excepturi in aute eiusmod, optio optio nam. Aliquam distinctio fugit voluptatum
nemo amet ab diam eos velit. Qui consectetur quasi dui eligendi etiam beatae ab
lacus. In cum commodi fermentum, magni placeat dolor laoreet minus sed officia
rem exercitationem aperiam fugit sunt pulvinar. Ullamcorper architecto sunt esse
molestie imperdiet, molestias harum porro nostrum illo eligendi autem. Ratione
velit nisi ipsam scelerisque pariatur ullamcorper explicabo.

Sint aut dolores incididunt morbi gravida, magna arcu fugit suspendisse error
purus. Culpa architecto lectus nostrud autem magnam, lectus cursus tristique
quidem exercitation exercitation pretium vero rerum numquam reprehenderit
consequatur. Deleniti cum neque convallis quas quas occaecat architecto cumque
veniam. Nobis laborum ipsum quam modi quas mollit interdum orci ultrices tempora
modi nulla nostrud voluptatum nisl et suscipit.

Incidunt ante iste integer non eos quod eget. Amet exercitationem laudantium
aperiam error ipsum inventore aenean amet facilis scelerisque elementum
architecto numquam suscipit. Nihil natus laudantium feugiat ipsum mollit minim.
Pulvinar tortor aliqua inventore turpis repellendus molestias nunc curabitur et
neque iure laoreet consequuntur vero anim inventore augue. Voluptatem porttitor
aspernatur laudantium numquam cum aliqua dolorum, porro incidunt volutpat.
Corporis facere facilisi ullamco eiusmod fuga iaculis quidem ex, optio nemo
aliquip quo non numquam.

Optio feugiat eiusmod ducimus praesentium sollicitudin, occaecati vestibulum
turpis neque tellus consequuntur eum arcu. Error vitae occaecat perspiciatis
odio fugiat commodi, natus porro varius aspernatur. Quo eu reprehenderit cillum,
officia phasellus scelerisque velit pulvinar ornare ullam magna at numquam
officia impedit. Error cupidatat veniam dignissim excepteur velit, qui
laboriosam cursus do consectetur.

Quia mattis sed pulvinar tempore magna, aenean odio ex tempor qui nisi commodi
natus. Scelerisque pellentesque quia nisl repellendus tristique cras posuere.
Aliquam id facere optio posuere dolorem viverra integer, nibh eiusmod quaerat
quae quisquam. Error vitae repellendus quisquam iste tristique sed cursus
facilis.

Ipsum qui eiusmod quis fermentum laoreet magnam illum vitae corrupti rerum
deserunt ratione. Aliquip nulla labore tellus facilisi minim ut augue porttitor
sint. Sit blanditiis eiusmod aspernatur quasi corrupti egestas inventore
tristique leo consequatur scelerisque incididunt at. Rerum inventore tempore
exercitation urna ad illo aliquip fugit. Facilisi dolorem feugiat vulputate arcu
facilisi, do adipisci est urna auctor sequi porttitor nunc. Aenean elementum
ullamco scelerisque iste perspiciatis scelerisque consectetur. Placeat iste
interdum nihil ab tristique arcu accusamus, dui dignissimos sed consequuntur
maxime varius pretium nesciunt magnam impedit. Eos blanditiis aliquid doloremque
illum nostrum quod nisl ipsam.

Sequi tristique lacus natus massa accusamus non. Molestie doloremque possimus
consequat eligendi imperdiet a nihil exercitationem doloremque molestias illo
cupiditate odit. Voluptas explicabo ante veritatis magna mauris laudantium
quisque volutpat laudantium, minim accusantium fuga tellus. Ducimus quae
accusamus expedita quisque ante excepturi doloremque, proident occaecati nobis.

Aliquam exercitationem mauris ex reprehenderit nulla cum scelerisque. Ornare
ipsum voluptatem perspiciatis iusto non cupidatat repellendus commodo animi
possimus quidem vel ipsam aenean elit deserunt aliquam. Esse urna error leo
fugit volutpat. Iure ducimus aenean quaerat numquam curabitur elementum expedita
sunt, quis aliquid suscipit occaecat eu. Tempus gravida purus incidunt tortor
veritatis feugiat ex, voluptas cupiditate lacus pellentesque. Ratione aspernatur
pretium impedit arcu in neque vulputate risus cupidatat.

Et augue arcu etiam odio elit erat interdum neque possimus. Cras pariatur
integer exercitation, interdum aliqua pretium suspendisse ullam exercitationem
nihil incididunt. Officia nostrum harum facere leo ratione quae. Corporis veniam
adipisci consequat sit nesciunt optio quisquam incidunt adipiscing cillum ante
dolorem, quis numquam facere. Neque convallis optio inventore velit facilis.
Integer quasi architecto molestias, consectetur magnam facere fugit esse nunc
eius. Provident cupiditate lacus libero fuga ullam. Beatae ea quidem duis
placeat, interdum dignissim nibh elementum pellentesque ullamco laboris deserunt
blanditiis.

Totam porttitor integer assumenda repellendus orci vitae sint. Odit excepturi
porro animi maxime mattis eligendi tincidunt enim sit corporis. Nostrum cum quod
explicabo lectus do blanditiis voluptatum deserunt quo consectetur, dolorem quo
laborum ad explicabo minim. Voluptatem minim commodi nibh tempore assumenda
animi error fugit, possimus posuere iusto magna id qui iaculis risus molestie.
Aperiam inventore irure orci libero excepturi cillum tempor scelerisque quis
minim nostrum, morbi cupidatat qui vitae. Scelerisque blanditiis libero
convallis eos cras. Et ut porro do excepturi velit varius libero.

Ducimus deleniti nostrud veritatis minim eget cillum. Eos nihil magni at laoreet
nulla culpa nam vel mollit convallis culpa occaecati nisl posuere totam. Aliqua
rutrum suscipit adipisci, arcu aliquam velit nulla quia molestie ea nunc dicta
qui molestias. Tempus nobis mauris eligendi, nulla veritatis eos labore dolores
rem rem ornare harum. Anim corporis incidunt illo labore ipsum diam excepteur
nesciunt consequat, esse sunt possimus est proident voluptatum sunt. Quas
facilis leo minus aut est doloremque irure.

Inventore dolorum consequat atque aliquid eligendi velit feugiat suscipit nihil.
Dolorum vestibulum suscipit totam corporis reprehenderit etiam ut molestie
posuere esse curabitur. Vulputate leo irure lacus tempora erat lacus accusantium
at vel fugiat laudantium ipsam. Mollitia exercitationem aliquid aliquid eiusmod
laborum natus tempora similique.

Massa ac sint aut in commodo tempora ea pretium facere. Harum facere aliquam
gravida aliquip molestiae minus cursus explicabo minim elementum aperiam feugiat
laudantium inventore quasi maxime eius. Orci nibh beatae cillum voluptas atque
fugiat facilisi quod voluptatum ex minima, varius facere quam. Laoreet aliqua
aliquam aenean consectetur porttitor eum ratione iure libero ipsa consequuntur.
Consectetur etiam urna nibh est corrupti fugiat volutpat nihil pulvinar
similique, enim nam ex. Modi enim iure reprehenderit accusamus facilis eu omnis
aute voluptate illo mollitia erat quod totam praesentium tellus. Natus iure ea
vitae occaecat quisquam.

Dolor posuere aliquip mollitia iusto culpa magna non posuere nisi quidem
similique fermentum consequatur risus. Molestias velit phasellus aute curabitur
accusamus. Esse illum consequuntur id pariatur diam id laoreet quidem nibh
ullamcorper iste tellus. Anim placeat consectetur libero dicta minus etiam odio
iusto, magna faucibus esse veritatis cum ipsam ullam magni. Quia suspendisse
posuere orci nulla ratione pellentesque ea, nibh labore cursus vero dolorum eius
minima enim. Elementum placeat dicta pariatur placeat laboris est iusto
exercitation minus ut ut quod posuere eget elementum blanditiis molestias.
Tortor voluptate fugit rerum excepturi veritatis quia ratione consequatur
eligendi aliqua elementum. Excepturi ultrices integer occaecat dui quae iusto.

Rutrum massa egestas urna minus perspiciatis egestas consectetur aut. Pulvinar
morbi doloremque dolores aliquid officia tristique magnam do nostrum dolore
aliquip auctor id eu. Orci quia consectetur ab vestibulum maxime voluptate.
Iaculis occaecat ut tempora tempor iure iusto nunc. Quam vestibulum elementum et
elementum numquam anim turpis qui.

Molestias dolore magni pulvinar praesentium sit ut aenean ullam ullamcorper cum
illo tempora sequi cumque ut. Quisque laborum cupiditate ut quae vestibulum
tellus unde, eligendi tempor aenean ac. Unde voluptatem eum eiusmod ipsa
volutpat nulla. Magna laborum tempus varius commodo sit laudantium irure egestas
cursus repellendus aute eu corrupti.

Cupiditate accumsan provident ex quo elit molestiae omnis quam, cursus cum nibh
soluta nostrum tortor harum rutrum. Gravida officia atque cupiditate voluptatem
consectetur iusto. Ut dolorum ab duis feugiat dolorem interdum quaerat, eaque
veritatis eu. Duis occaecat explicabo pellentesque dolorem anim. Beatae irure
erat corporis harum ornare laoreet ultrices tortor tempus placeat quia error
pariatur beatae nostrum. Facilis nihil distinctio distinctio vero commodo iusto
convallis ipsa quae.

Illo phasellus maxime ullam iste quam massa ratione odit rutrum dignissimos.
Quam natus tellus quisque arcu magna interdum magnam placeat explicabo
architecto ullamco, modi aute anim scelerisque. Molestias massa consequuntur
cras etiam sollicitudin lorem integer autem. Diam possimus mollitia laboris at
totam lectus interdum repellendus amet ipsa, commodi leo illo ipsa modi. Rem
erat praesentium accusantium, fugit dui rerum a purus dignissimos mollit aperiam
aliquam impedit excepturi phasellus. Voluptatum ut iste adipiscing elementum
iaculis cupidatat. Commodo qui nulla voluptate pretium numquam vestibulum illum
facilisi vulputate tincidunt fermentum interdum suspendisse, ullamco turpis
faucibus faucibus. Commodo occaecat sunt exercitation beatae cumque vulputate
massa fugiat magnam cillum pretium voluptate do.

Ipsum omnis posuere mauris impedit magni fermentum risus dolor dolorum.
Excepturi convallis eget curabitur ut tempor praesentium quasi aute adipiscing
repellendus odio illum. Doloremque diam ante auctor natus adipiscing. Nemo omnis
placeat tellus aliquid dolores pulvinar aliquam gravida incidunt dolore mattis
dignissimos.

Laoreet vulputate eligendi dolore reprehenderit ullamco proident molestie.
Molestie nemo quia omnis rerum et dolorem eos tempor consequat voluptatum. Id
enim eget anim minima velit nam tempora provident. Nobis optio imperdiet minima
laborum aliquid viverra excepturi.

Magna est perspiciatis illo iaculis consequuntur enim faucibus cupiditate quam
massa, iure doloremque sit do enim soluta porro. Minus id vitae illo minima
magnam. Fuga dolores dui diam eu numquam arcu ultrices. Sint facilis at massa,
praesentium scelerisque curabitur aliquip eaque faucibus omnis neque neque.
Ratione quas morbi praesentium officia minus dignissimos iusto dicta. Eos
veritatis turpis accumsan dignissim ut curabitur vestibulum pulvinar beatae
quae. Ullamco dolores perspiciatis neque placeat diam fugit ullamco, doloremque
minim et quidem eiusmod.

Duis explicabo leo tempora lacus irure auctor ratione voluptatem posuere. Quas
sequi est ullamco diam facilis, esse id aliquam modi suscipit distinctio
pulvinar. Ut mollitia mollit posuere illo elit convallis deleniti eu, dolor
fermentum molestiae sed dolores. Quasi risus laboris vitae praesentium nulla
pulvinar laboris ipsam culpa. Quod exercitationem culpa consectetur posuere
mauris laboris cupiditate ullamco tempus mattis volutpat nulla vero anim magna
adipiscing. Vel rerum officia aliquid quasi ab id.

Dolore ante porro consequuntur ac dignissimos laudantium ipsa facilisi anim
nisi, nostrum odit ut nihil ullam. Ab magni minim id accumsan accusamus. Posuere
eget massa voluptate elementum, accusamus laoreet reprehenderit perspiciatis
omnis in rem varius turpis. Consequuntur doloremque cursus nisi magna ducimus
reprehenderit, exercitationem eaque quod fugit arcu facilisi vero. Do enim
ornare rutrum sit arcu occaecat volutpat soluta nunc quas adipiscing at harum,
fermentum faucibus minim.

Culpa aspernatur lacus sint incididunt numquam quisquam eu modi voluptate soluta
voluptas atque, tortor magnam ullamcorper aliqua. Egestas aliquam ultrices
architecto ornare ultrices eius totam mauris modi occaecati adipiscing cumque.
Accusamus vestibulum dicta morbi consequat, quaerat risus porttitor risus fugit
unde. Doloremque molestiae sed sit fuga optio tortor mattis eu feugiat quam
pulvinar consectetur quo volutpat.

Purus voluptas excepturi aliquip auctor incididunt dolore sequi architecto,
excepteur neque qui nihil veritatis. Nostrud egestas quisquam vulputate
inventore laboris. Expedita minim varius faucibus in cupiditate orci mollitia
odio. Aspernatur quia nisi elit quos dolorum porttitor aperiam aspernatur eaque
convallis fermentum.

Fuga est explicabo aut at ab vel erat integer explicabo quas egestas, augue
commodi assumenda cupiditate in. Iaculis augue ad assumenda exercitationem minim
at natus nemo quisquam, etiam suscipit feugiat accumsan. Aspernatur praesentium
totam minus tristique, vulputate voluptate dolores molestias lorem culpa ornare
fermentum culpa consectetur eaque eos eaque. Incididunt eget illum enim labore
quisquam architecto explicabo. Vel dolorum posuere nobis laborum natus nihil
deleniti ipsam aut.

Ab velit fugit eum similique nisi fermentum ratione sunt eu. Eum in
reprehenderit risus sunt nunc voluptas natus commodo enim et neque velit. Esse
cumque vestibulum fugit vitae est eligendi provident pellentesque nostrud
laboris vitae molestie. Faucibus eius rerum quisque fugiat facere autem urna
modi deserunt nam. Orci qui maxime ad veniam pretium ipsum vel.

Quos eligendi scelerisque pellentesque ante rerum sit quod quod iaculis omnis
lacus consectetur. Ducimus occaecati convallis possimus impedit quo faucibus
aperiam interdum. Iusto mollitia gravida magni laudantium ultrices ullamcorper
suspendisse pellentesque illum mauris aenean quo vitae explicabo. Massa natus
nostrum ullamco aspernatur aut qui dolorum occaecati odit exercitationem cras
numquam nibh aliquam modi voluptatem numquam. Vitae quaerat eu vitae quod in aut
ac auctor duis distinctio lectus.

Pariatur molestie distinctio interdum facilisi fugiat ipsum quia, optio morbi
pariatur laoreet consequuntur excepturi ad. Ullamcorper vestibulum aspernatur
autem scelerisque varius pretium consequat exercitation error excepteur ipsa.
Labore exercitation iure atque incidunt posuere perspiciatis inventore est, ante
enim aliquam repellendus porro. Aut optio quos cras urna voluptatem pulvinar
dolores libero cum, minim corporis eu minus imperdiet vero. Cupiditate
cupiditate nostrum occaecati in fugit adipisci provident nihil tempore deleniti
inventore nam imperdiet fuga ab. Eius quaerat placeat repellendus quod animi
molestie augue quos. Cupiditate facere etiam deleniti ipsam autem ea officia
sunt laboris, magnam vitae nostrum esse. Autem exercitation exercitationem sint
ipsam nisi, cum reprehenderit omnis placeat quos enim ullamcorper nihil nam.

Doloremque erat autem cupidatat facilisi pellentesque consequat. Fuga illum
natus consectetur molestie feugiat impedit cupiditate laboriosam nostrud massa
pellentesque ullamcorper numquam. Minima cras laboris elementum consectetur
cupiditate esse similique. Nisi aliquip suscipit expedita veniam ac laboriosam,
commodo cursus reprehenderit feugiat vestibulum minus. Ornare laboris illo porro
similique integer laboris cras aspernatur modi adipisci quod. Adipiscing eget do
massa elementum culpa quis ipsam modi purus.

Lectus aute molestias autem eaque quidem mauris risus volutpat facere mattis
risus quam aliqua. Mauris dignissimos volutpat impedit augue provident,
scelerisque occaecat quaerat dolorum enim tellus adipiscing. Incidunt suscipit
vulputate beatae quidem repellendus dolorem. Repellendus provident morbi
pariatur exercitation sunt porro nibh non. Cras nihil consectetur quisquam diam
reprehenderit diam rem, anim molestiae exercitation magni. Et voluptate placeat
eligendi eligendi molestias eaque veniam. Voluptatum totam optio reprehenderit
atque commodo vestibulum quaerat quisque id ullamcorper anim vulputate eget.

Suscipit commodi dolorum consequatur porttitor et scelerisque dolorum quas
similique optio fugiat laboris consequat molestie non eaque. Inventore
architecto nostrud quod tempora qui at harum leo quae eius pellentesque. Ipsa
veniam laboriosam etiam mollit a suspendisse quidem sint proident at. Nostrud
odit perspiciatis expedita sit animi, quod magni fugit dignissimos vitae
imperdiet rutrum. Scelerisque eiusmod ex maxime molestie commodi modi
sollicitudin laboriosam quisque excepteur.

Auctor nobis quisquam sequi ipsam accusamus. Unde soluta corporis incidunt ipsa
a volutpat. Deserunt vulputate pariatur turpis commodi tempora nunc eos
corporis, tellus urna tempor. Ducimus aspernatur facilisi odit tristique nunc
cras aliquip fugit nobis erat.

Occaecat at placeat atque a dignissim iusto architecto commodi nam do libero. Ac
perspiciatis excepteur rerum beatae voluptatum. Pellentesque commodi iusto
aperiam dolor feugiat, assumenda proident rem augue augue esse. Fermentum quidem
reprehenderit quaerat tellus commodo nulla vulputate. Consequat ante magnam modi
ac nibh nunc cras incidunt exercitation posuere, dignissim nobis quae
consequuntur ullamcorper.

Tortor auctor consectetur quaerat blanditiis morbi pretium. Exercitation
vestibulum imperdiet esse quo consectetur dolorum eget numquam aspernatur
dolorum minim. Nesciunt eiusmod quis varius pariatur ad sit sint occaecati
tempor eos diam libero nesciunt, lectus curabitur quae. Quisquam tortor quod
veritatis doloremque laborum. Aute doloremque lacus nostrum natus aperiam magnam
tempus voluptate accumsan voluptatum explicabo.

Sunt sequi molestiae illum facere mauris orci cum quasi iste veritatis
voluptatum. Morbi ante accumsan ea dignissimos aliqua. Velit quo fugit
laudantium elementum nobis. Laoreet qui illo impedit phasellus gravida
aspernatur nostrum massa massa nihil convallis eius aspernatur error arcu
lectus. Convallis massa etiam fugiat morbi nostrud quasi, sed nunc orci nulla
animi error perspiciatis incididunt pretium veritatis sint.

Autem ipsa nibh nesciunt amet, error odit pulvinar occaecati pulvinar cum
beatae. Ac corrupti lacus veniam excepturi, lorem libero quisquam risus posuere
duis cras facilisi cillum quae quis tellus. Totam adipisci eum rem imperdiet
egestas magna animi ea porttitor voluptas molestie nobis, architecto lacus ipsa
lectus explicabo. Facilis corporis dui quia augue tincidunt molestias omnis.

Pulvinar lectus a aliquam soluta sunt accumsan dolores aliquam. Facere feugiat
ullamcorper consequuntur cumque urna vero soluta aenean minim ratione ullam
porttitor. Do et dolorum illo ullamco posuere est egestas rutrum, architecto
molestias facilisi. Cumque do ratione libero voluptatem aliquam.

Tempor irure suscipit eiusmod quidem sint error. Assumenda minim ipsa ac facilis
deserunt eligendi modi quisquam eos pulvinar. Facilis nam viverra laborum quia
quidem deleniti, proident totam mauris quas quod dolores. Dolore mattis
excepturi nostrud sequi pellentesque. Veniam eum a quas occaecati faucibus.
Pretium erat augue diam magnam voluptatem dolorem illum laboris vestibulum anim
viverra consequat porttitor eius at aliquam. Id phasellus tortor facilisi, ipsam
voluptas quae aspernatur mollit atque laudantium commodo nostrum rerum.

Vestibulum commodi dolorem eligendi duis, sit esse unde ratione fugiat phasellus
scelerisque provident etiam est inventore. Commodo quis quia mollitia aut
convallis aut cras inventore. Esse iaculis beatae massa expedita, vestibulum
quia dicta inventore erat ipsum ea sollicitudin. Ornare eos rutrum placeat
perspiciatis neque aliqua dignissimos sed soluta etiam consequatur at porttitor,
dolorum vitae expedita fugit. Duis rerum volutpat cum adipisci veniam harum
sollicitudin inventore minima. Maxime dolorum atque ipsum augue ratione quod
consectetur blanditiis accumsan anim scelerisque quis voluptatem distinctio
commodi deleniti. Ornare non varius numquam, aspernatur mollitia morbi duis
ullamco reprehenderit architecto.

Integer repellendus cillum at tristique sint scelerisque repellendus eu
blanditiis, aliqua vel ipsum aliquid culpa ultrices. Adipisci fermentum orci
imperdiet cum exercitationem dignissim turpis, cupiditate eget eius interdum
tempore. Nihil dolores numquam elit lacus id tempora maxime iusto anim assumenda
eius, feugiat consectetur illum. Non vulputate ratione mauris quod accusamus
volutpat fermentum quisquam. Expedita iusto mauris quisquam laboriosam excepturi
ullam modi, laoreet et fuga egestas cupidatat ad est natus distinctio.

Volutpat iste magnam expedita qui mollitia dolore voluptas corporis auctor
dolorum occaecati doloremque eaque magni reprehenderit quo ullamco. Velit
distinctio molestie sint voluptatem quos fuga exercitationem ut sequi volutpat
sint cum cumque dolorem nam est rem. Ullam nam adipisci placeat phasellus
exercitationem velit molestiae modi consequat modi. Tempora viverra laborum
mattis error cum laboris aenean at amet dolore neque distinctio accusantium
magna iusto a eu.

Commodi excepteur possimus cumque ullamcorper ratione sint suspendisse et anim
accusantium consequatur morbi placeat ullamco consequat quidem aute. Vero
aperiam facilisi placeat vel, odio fugit morbi auctor ex eos. Velit incididunt
quo nostrum vero laboriosam nunc est cum porro vitae minus pellentesque tempus,
unde nihil quisque. Reprehenderit cum faucibus erat, proident pariatur elit
cillum cumque pretium a velit phasellus velit molestias. Neque est ullamcorper
repellendus vitae nibh distinctio nostrum.

Ut lacus consequat eu purus architecto dolorem. Voluptatem est cras nostrud
tempore vestibulum assumenda risus porro officia nostrum. Interdum ac ea dicta
dolorum pellentesque ante exercitation dui quisque aut. Feugiat incidunt
proident illum viverra cras. Laborum tempora faucibus exercitation mauris
faucibus auctor scelerisque iusto quisque suscipit molestie. Do corrupti
inventore aperiam quos sint adipiscing elit accusantium est duis veniam augue
aperiam excepteur culpa. Proident architecto maxime vel tortor voluptate at ex.
Voluptatum nihil tincidunt labore placeat adipisci in, vel occaecat cras
nesciunt tempus incididunt corporis aliquip.

Perspiciatis minim posuere ultrices pretium mattis ea odio, eiusmod enim dolorem
atque. Similique laboris convallis aliquip, explicabo a imperdiet assumenda elit
risus odio nobis nemo iusto. Culpa nostrum eligendi voluptate arcu iure sint
autem erat. Fugit iste laboris tortor odio ea at nulla mauris fuga cupiditate,
facilis tempore fermentum facilis cupiditate interdum aliquam. Do sequi eaque
modi anim consequuntur quaerat perspiciatis odit atque.

Excepturi rem mattis id viverra quam morbi dolor minim anim similique, fuga
rerum lorem illum vitae. Tempora dolorem iure enim arcu fugit, tristique
sollicitudin porttitor adipiscing laoreet molestias totam libero quos. Veniam
quam interdum cum velit voluptatem cras. Rem cursus cillum aliqua impedit arcu
voluptatum orci incididunt.

Consequatur sed natus duis est ullam pretium ullamco rem ante assumenda fuga
minima fugit minim etiam. Ipsam ullamco tellus accumsan quisque, phasellus nisl
morbi lorem quisquam illum aute illo consequuntur. Modi quis auctor quisque
elementum suspendisse massa. Tempor id ea feugiat occaecat, laboriosam molestias
nesciunt iure aenean cum. Nesciunt orci pellentesque gravida aenean fugit tempus
tempora eu, pariatur dolorem aliquid purus iure ullamcorper.

Rerum quod eos error eius similique laboris soluta perspiciatis ornare auctor.
Commodo enim voluptas purus integer quidem rutrum et eaque. Illo neque numquam
assumenda curabitur integer, dignissim ullam risus iaculis pulvinar laboriosam
quas libero suspendisse facilisi risus. Error porro laudantium harum commodo
quis sit.

Adipisci cum cursus tempor sed deserunt sequi amet dolorum, adipiscing ipsa
aliquid ullamcorper explicabo placeat. Laudantium fugit nostrud ultrices
blanditiis orci adipisci doloremque facilisi laboris natus interdum cumque.
Morbi minim exercitation excepturi, corrupti sequi tincidunt duis quae
scelerisque pariatur at eiusmod. Sollicitudin molestias quis vitae dignissim
soluta distinctio numquam.
"""

WORDS = LOREM_IPSUM.split()


def get_lorem_words(count: int) -> str:
    """Return `count` words of Lorem Ipsum, cycling if the block runs out."""
    return " ".join(WORDS[i % len(WORDS)] for i in range(count))

# Nominal size per file. KB is None because the files are already in the
# kilobyte range, so nothing needs to be done for it. Every other option gets
# a random 1-10% extra on top (see EXTRA_MIN / EXTRA_MAX), so files are always
# at least the nominal size, never under it. "1TB" files therefore come out
# between roughly 1.01 TB and 1.10 TB.
FILE_SIZE_BYTES = {
    "1KB": None,
    "1MB": 1024 ** 2,
    "1GB": 1024 ** 3,
    "10GB": 10 * 1024 ** 3,
    "100GB": 100 * 1024 ** 3,
    "1TB": 1024 ** 4,
}

# Random extra, as a fraction of the target size
EXTRA_MIN = 0.01
EXTRA_MAX = 0.10

# Duplicated content is written in chunks of about this size, so a large local
# file never has to be held in memory all at once.
CHUNK_BYTES = 16 * 1024 ** 2

# Files at least this big also log their own progress (every 10%), since a
# single file can take a long time and the per-file 5% logs would stay silent.
LARGE_FILE_LOG_BYTES = 10 * 1024 ** 3

# Files at least this big are NOT written to local disk. They are generated
# and sent straight to S3 as a multipart upload, a part at a time.
STREAM_TO_S3_BYTES = 100 * 1024 ** 3

# Multipart settings for the streamed route
MIN_PART_BYTES = 64 * 1024 ** 2   # smallest part size we will use
MAX_PARTS_TARGET = 9000           # S3's hard limit is 10,000 parts per object
STREAM_CONCURRENCY = 8            # parts uploading at the same time


def format_bytes(n: float) -> str:
    """Human-readable size, e.g. 1572864 -> '1.5 MB'."""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} PB"


def create_file(key: str, target_bytes: Optional[int] = None, logger=None) -> str:
    """Generate random-length content and write it to a local file.

    If target_bytes is set, the generated body is duplicated (one copy per
    line) until the file reaches that size, plus a random 1-10% more so sizes
    vary from file to file. The file ends on a whole copy rather than cutting
    a word in half.

    If a logger is passed, very large files log their own progress every 10%.
    """
    word_count = random.randint(MIN_WORDS, MAX_WORDS)
    body = get_lorem_words(word_count)

    path = Path(key)
    path.parent.mkdir(parents=True, exist_ok=True)

    if target_bytes is None:
        path.write_text(body, encoding="utf-8")
        return key

    unit = (body + "\n").encode("utf-8")

    # Random 1-10% on top of the target, then round up to whole copies
    padded_target = target_bytes * (1 + random.uniform(EXTRA_MIN, EXTRA_MAX))
    copies_needed = math.ceil(padded_target / len(unit))
    final_size = copies_needed * len(unit)

    copies_per_chunk = max(1, CHUNK_BYTES // len(unit))
    chunk = unit * copies_per_chunk
    full_chunks, leftover = divmod(copies_needed, copies_per_chunk)

    log_progress = logger is not None and final_size >= LARGE_FILE_LOG_BYTES
    next_log = 10

    with path.open("wb") as f:
        for n in range(1, full_chunks + 1):
            f.write(chunk)
            if log_progress:
                percent = n * 100 // full_chunks
                if percent >= next_log:
                    logger.info(
                        f"  {path.name}: {percent}% written "
                        f"({format_bytes(n * len(chunk))} of ~{format_bytes(final_size)})"
                    )
                    next_log = (percent // 10 + 1) * 10
        if leftover:
            f.write(unit * leftover)

    return key


def stream_file_to_s3(s3_client, bucket: str, key: str, target_bytes: int, logger) -> int:
    """Generate a large file and upload it straight to S3 as a multipart upload.

    Nothing is written to local disk. The duplicated content is identical for
    every full part, so one part-sized buffer (64-125 MB) is built once and
    shared by all upload threads; memory use does not grow with file size.

    Returns the number of bytes uploaded. If anything fails, the multipart
    upload is aborted so no orphaned parts are left behind in the bucket.
    """
    body = get_lorem_words(random.randint(MIN_WORDS, MAX_WORDS))
    unit = (body + "\n").encode("utf-8")

    # Same sizing rule as the local route: target + random 1-10%, whole copies
    padded_target = target_bytes * (1 + random.uniform(EXTRA_MIN, EXTRA_MAX))
    copies_needed = math.ceil(padded_target / len(unit))
    final_size = copies_needed * len(unit)

    # Pick a part size that keeps the part count safely under S3's 10,000 limit
    part_target = max(MIN_PART_BYTES, -(-final_size // MAX_PARTS_TARGET))
    copies_per_part = max(1, part_target // len(unit))
    full_parts, leftover = divmod(copies_needed, copies_per_part)
    total_parts = full_parts + (1 if leftover else 0)

    part_body = unit * copies_per_part                       # shared by all full parts
    last_body = unit * leftover if leftover else part_body   # final, smaller part

    logger.info(
        f"  {key.rsplit('/', 1)[-1]}: streaming ~{format_bytes(final_size)} to S3 "
        f"in {total_parts:,} parts of ~{format_bytes(len(part_body))}"
    )

    upload_id = s3_client.create_multipart_upload(
        Bucket=bucket, Key=key, ContentType="text/plain", ChecksumAlgorithm="CRC32"
    )["UploadId"]

    def send_part(part_number: int) -> dict:
        data = last_body if (leftover and part_number == total_parts) else part_body
        resp = s3_client.upload_part(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            PartNumber=part_number,
            Body=data,
            ChecksumAlgorithm="CRC32",
        )
        return {
            "ETag": resp["ETag"],
            "PartNumber": part_number,
            "ChecksumCRC32": resp["ChecksumCRC32"],
        }

    parts = []
    try:
        with ThreadPoolExecutor(max_workers=STREAM_CONCURRENCY) as pool:
            pending = set()
            next_part = 1
            next_log = 10
            while next_part <= total_parts or pending:
                # Keep a bounded number of parts in flight
                while next_part <= total_parts and len(pending) < STREAM_CONCURRENCY:
                    pending.add(pool.submit(send_part, next_part))
                    next_part += 1

                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    parts.append(future.result())  # raises if a part ultimately failed

                percent = len(parts) * 100 // total_parts
                if percent >= next_log:
                    logger.info(
                        f"  {key.rsplit('/', 1)[-1]}: {percent}% uploaded "
                        f"({len(parts):,}/{total_parts:,} parts)"
                    )
                    next_log = (percent // 10 + 1) * 10

        parts.sort(key=lambda p: p["PartNumber"])
        s3_client.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )
    except BaseException:
        s3_client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        raise

    return final_size

@flow(name="generate-lorem-files",
    log_prints=True,
    flow_run_name="{runner}_" + f"{get_time()}"
)
def generate_files_flow(
    bucket: str,
    runner: str,
    number: int = 20,
    file_size: Literal["1KB", "1MB", "1GB", "10GB", "100GB", "1TB"] = "1KB",
) -> str:
    """
    Args:
        bucket (str): Bucket name of where the output goes to, such as "ccdi-dcc"
        runner (str): Unique runner name, used as the S3 directory
        number (int): How many files to generate. Defaults to 20.
        file_size (str): Approximate size of each file. "1KB" (default) leaves
            files as generated. "MB", "GB", "10GB", "100GB" and "1TB" duplicate
            the generated content until each file is at least that size, plus
            a random 1-10% more. Files of 100GB and larger are streamed
            straight to S3 instead of being written to local disk first.
            Please only do 1 file at a time for these large sizes.

    Returns:
        The name of the generated-files folder.
    """
    logger = get_run_logger()

    if number < 1:
        logger.error(f"Invalid number of files specified: {number}")
        number = 20
        logger.info("Defaulting number of files to 20.")

    target_bytes = FILE_SIZE_BYTES[file_size]
    stream_to_s3 = target_bytes is not None and target_bytes >= STREAM_TO_S3_BYTES

    # One timestamp for the whole run, so every file lands in the same folder
    timestamp = get_time()
    folder = f"generated_files_{file_size}_{timestamp}"
    runner = runner.strip("/")

    # At least 6 digits (file_000001); wider if number >= 1000000
    width = max(6, len(str(number)))

    if target_bytes:
        low = number * target_bytes * (1 + EXTRA_MIN)
        high = number * target_bytes * (1 + EXTRA_MAX)
        logger.info(
            f"File size: {file_size} (+{EXTRA_MIN:.0%} to +{EXTRA_MAX:.0%} random "
            f"extra per file). Estimated total: {format_bytes(low)} to {format_bytes(high)}"
        )
    else:
        logger.info("File size: 1KB (files left as generated)")

    if stream_to_s3:
        # Large files: generate and send straight to S3, no local disk needed
        logger.info(
            f"Streaming {number:,} files directly to s3://{bucket}/{runner}/{folder}/ "
            f"(no local files, so no upload step afterwards)"
        )
        s3_client = set_s3_resource().meta.client
    else:
        # Step 1: create every file locally
        Path(folder).mkdir(parents=True, exist_ok=True)
        logger.info(f"Generating {number:,} files in local folder {folder}")

    run_start = time.perf_counter()
    next_milestone = 5
    for i in range(1, number + 1):
        file_name = f"file_{i:0{width}d}.txt"
        if stream_to_s3:
            stream_file_to_s3(
                s3_client, bucket, f"{runner}/{folder}/{file_name}", target_bytes, logger
            )
        else:
            create_file(f"{folder}/{file_name}", target_bytes, logger)

        percent = i * 100 // number
        if percent >= next_milestone:
            elapsed = time.perf_counter() - run_start
            logger.info(
                f"Progress: {percent}% ({i:,}/{number:,} files "
                f"{'uploaded' if stream_to_s3 else 'created'}, {elapsed:,.1f}s elapsed)"
            )
            # Jump to the next multiple of 5 above the current percent
            next_milestone = (percent // 5 + 1) * 5

    create_time = time.perf_counter() - run_start

    if stream_to_s3:
        logger.info(f"All {number:,} files streamed to S3 in {create_time:,.1f}s")
    else:
        logger.info(f"All {number:,} files created locally in {create_time:,.1f}s")

        # Step 2 (final): upload the completed folder
        logger.info(f"Starting upload to s3://{bucket}/{runner}/")
        upload_start = time.perf_counter()

        folder_ul(
            local_folder=folder,
            bucket=bucket,
            destination=runner,
            sub_folder=""
        )

        upload_time = time.perf_counter() - upload_start
        logger.info(f"Upload finished in {upload_time:,.1f}s")

    total_time = time.perf_counter() - run_start
    logger.info(
        f"Done. Created {number:,} files in the s3 location "
        f"s3://{bucket}/{runner}/{folder} (total {total_time:,.1f}s)"
    )
    return folder