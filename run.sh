#!/bin/bash
# gdb --args 

# numactl --membind 0 ./build/pagerank /disk/wfn/graph/data/twitter-2010.bin 41652230 3 12
echo "NO membind"
for i in 5 ; do
    echo "====================="
    echo "Machine $i"
    numactl --membind 0 ./build/pagerank /disk/wfn/graph/data/twitter-2010.bin 41652230 50 $((i * 12)) $((i * 12))
done
# echo "====================="
# echo "membind 0"
# for i in $(seq 1 8); do
#     echo "====================="
#     echo "Machine $i"
#     numactl --membind 0 ./build/pagerank /disk/wfn/graph/data/twitter-2010.bin 41652230 50 $((i * 12)) $((i * 12))
# done
# echo "====================="
# echo "membind 4"
# for i in $(seq 1 8); do
#     echo "====================="
#     echo "Machine $i"
#     numactl --membind 4 ./build/pagerank /disk/wfn/graph/data/twitter-2010.bin 41652230 50 $((i * 12)) $((i * 12))
# done
# echo "====================="
# echo "MPI"
# echo "====================="
# cd ../ggraph-distri
# ./mpi.sh
# numactl --membind 4 ./build/pagerank /disk/wfn/graph/data/twitter-2010.bin 41652230 3 12
# ./build/pagerank cnr-2000.binedgelist 325557 1 12

# cnr-2000.binedgelist 325557 1

# /disk/wfn/graph/data/twitter-2010.bin 41652230 3 12

# /disk/wfn/graph/data/twitter-2010.bin 41652230 50 $((i * 12)) $((i * 12))