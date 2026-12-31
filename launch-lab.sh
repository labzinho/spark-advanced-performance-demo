#!/usr/bin/env bash
# ==============================================================================
# Script de Provisionamento Automático - Laboratório Apache Spark Advanced (desempenho)
# Autor: Prof. Barbosa (infobarbosa@gmail.com)
# Repositório: https://github.com/labzinho/spark-advanced-performance-demo
# ==============================================================================

set -euo pipefail

# Tag da imagem do laboratório. A imagem é compartilhada com outros labs de
# Spark, e este roteiro foi validado com a v2. Para testar uma branch da
# imagem, troque pelo nome da branch (o CI publica uma tag com esse nome).
IMAGE_TAG="v2"

# Desabilitar o pager padrao da AWS CLI (evita que comandos travem no less/END)
export AWS_PAGER=""

# Cores para output formatado
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m' # No Color

echo -e "${CYAN}${BOLD}"
echo "==================================================================="
echo "   LABORATÓRIO APACHE SPARK AVANÇADO: DESEMPENHO                   "
echo "   Provisionamento Automatizado via AWS CloudShell                 "
echo "==================================================================="
echo -e "${NC}"

# ------------------------------------------------------------------------------
# 1. Validação de Região e Descoberta de Rede
# ------------------------------------------------------------------------------
echo -e "${BLUE}[1/6] Identificando região e infraestrutura de rede...${NC}"

# Identificar a região atual
AWS_REGION=$(aws ec2 describe-availability-zones --query 'AvailabilityZones[0].RegionName' --output text 2>/dev/null || echo "${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}")
echo -e "  -> Região detectada: ${BOLD}${AWS_REGION}${NC}"

if [ "${AWS_REGION}" != "us-east-1" ]; then
    echo -e "${YELLOW}  [AVISO] O roteiro usa a região Norte da Virgínia (us-east-1). A instância será criada em ${AWS_REGION}: procure por ela nessa região.${NC}"
fi

# Localizar VPC Padrão (isDefault=true)
VPC_ID=$(aws ec2 describe-vpcs \
    --region "${AWS_REGION}" \
    --filters "Name=isDefault,Values=true" \
    --query "Vpcs[0].VpcId" \
    --output text)

if [ -z "${VPC_ID}" ] || [ "${VPC_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Nenhuma VPC padrão encontrada na região ${AWS_REGION}.${NC}"
    echo -e "  Crie uma (não tem custo) e execute este script de novo:"
    echo -e "    ${BOLD}aws ec2 create-default-vpc --region ${AWS_REGION}${NC}"
    exit 1
fi
echo -e "  -> VPC Padrão: ${BOLD}${VPC_ID}${NC}"

# Tipos de instância aceitos, em ordem de preferência: todos com 2 vCPUs e 8 GB.
# Os seguintes só são usados se a conta ou a região não aceitarem o anterior.
# A m7i-flex.large fica por último: ela atende as contas novas no plano gratuito
# (Free plan), mas contas com restrição de tipos podem bloqueá-la.
INSTANCE_TYPES=("t3.large" "t2.large" "m7i-flex.large")

# Zonas de disponibilidade que oferecem um tipo de instância (separadas por vírgula)
zonas_com_oferta() {
    aws ec2 describe-instance-type-offerings \
        --region "${AWS_REGION}" \
        --location-type availability-zone \
        --filters "Name=instance-type,Values=$1" \
        --query "InstanceTypeOfferings[].Location" \
        --output text | tr '\t' ','
}

# Subnet pública da VPC padrão numa zona que oferece o tipo: nem toda zona oferece
# todos (ex.: a us-east-1e não oferece t3). Só as subnets padrão da VPC interessam,
# porque uma conta em uso pode ter subnets privadas na mesma VPC.
subnet_para() {
    local azs
    azs=$(zonas_com_oferta "$1")
    [ -n "${azs}" ] && [ "${azs}" != "None" ] || return 0
    aws ec2 describe-subnets \
        --region "${AWS_REGION}" \
        --filters "Name=vpc-id,Values=${VPC_ID}" "Name=default-for-az,Values=true" "Name=availability-zone,Values=${azs}" \
        --query "Subnets[0].SubnetId" \
        --output text | sed 's/^None$//'
}

# ------------------------------------------------------------------------------
# 2. Configuração do Security Group (lab-spark-sg)
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[2/6] Configurando Security Group...${NC}"
SG_NAME="lab-spark-sg"

# Verificar se o Security Group já existe
SG_ID=$(aws ec2 describe-security-groups \
    --region "${AWS_REGION}" \
    --filters "Name=group-name,Values=${SG_NAME}" "Name=vpc-id,Values=${VPC_ID}" \
    --query "SecurityGroups[0].GroupId" \
    --output text 2>/dev/null || true)

if [ -z "${SG_ID}" ] || [ "${SG_ID}" == "None" ]; then
    echo -e "  -> Criando Security Group '${SG_NAME}'..."
    SG_ID=$(aws ec2 create-security-group \
        --region "${AWS_REGION}" \
        --group-name "${SG_NAME}" \
        --description "Security group para os Laboratorios Apache Spark (code-server e SSH)" \
        --vpc-id "${VPC_ID}" \
        --query "GroupId" \
        --output text)
    echo -e "  -> Security Group criado: ${BOLD}${SG_ID}${NC}"
else
    echo -e "  -> Security Group existente encontrado: ${BOLD}${SG_ID}${NC}"
fi

# Regras de Entrada (Inbound): Porta 8080 (IDE) e Porta 22 (SSH)
echo -e "  -> Assegurando regras de entrada (Portas 8080 e 22)..."
aws ec2 authorize-security-group-ingress \
    --region "${AWS_REGION}" \
    --group-id "${SG_ID}" \
    --protocol tcp \
    --port 8080 \
    --cidr 0.0.0.0/0 >/dev/null 2>&1 || true

aws ec2 authorize-security-group-ingress \
    --region "${AWS_REGION}" \
    --group-id "${SG_ID}" \
    --protocol tcp \
    --port 22 \
    --cidr 0.0.0.0/0 >/dev/null 2>&1 || true
# Nota: as interfaces do Spark (4040, 8081, 18080) nao sao expostas; sao abertas pelo
# proxy do code-server, em http://<IP>:8080/proxy/<porta>/

# ------------------------------------------------------------------------------
# 3. Resolução da AMI (Ubuntu Server 24.04 LTS amd64)
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[3/6] Consultando AMI mais recente do Ubuntu Server 24.04 LTS...${NC}"
SSM_PARAM="/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"

AMI_ID=$(aws ssm get-parameter \
    --region "${AWS_REGION}" \
    --name "${SSM_PARAM}" \
    --query "Parameter.Value" \
    --output text 2>/dev/null || true)

if [ -z "${AMI_ID}" ] || [ "${AMI_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Falha ao recuperar o ID da AMI via SSM Parameter Store.${NC}"
    exit 1
fi
echo -e "  -> AMI Ubuntu 24.04 LTS: ${BOLD}${AMI_ID}${NC}"

# ------------------------------------------------------------------------------
# 4. Lançamento da Instância EC2 (sempre uma nova, com data e hora no nome)
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[4/6] Lançando a instância EC2...${NC}"
# Cada execução cria uma instância NOVA, com data e hora (de Brasília) no nome,
# para não colidir com instâncias de execuções anteriores.
INSTANCE_PREFIX="lab-spark-advanced"
INSTANCE_TAG_NAME="${INSTANCE_PREFIX}-$(TZ=America/Sao_Paulo date +%Y-%m-%d_%H_%M_%S)"

# Instâncias de execuções anteriores não são alteradas, mas têm custo enquanto existirem
PREVIOUS_INSTANCES=$(aws ec2 describe-instances \
    --region "${AWS_REGION}" \
    --filters "Name=tag:Name,Values=${INSTANCE_PREFIX}*" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query "Reservations[].Instances[].[Tags[?Key=='Name']|[0].Value,InstanceId,State.Name]" \
    --output text 2>/dev/null || true)

if [ -n "${PREVIOUS_INSTANCES}" ]; then
    echo -e "${YELLOW}  [AVISO] Instâncias de execuções anteriores deste laboratório (não serão alteradas):${NC}"
    echo "${PREVIOUS_INSTANCES}" | sed 's/^/       /'
    echo -e "${YELLOW}  Este script não religa instâncias anteriores. Para continuar numa delas, siga 'Retomando o laboratório' no README.${NC}"
    echo -e "${YELLOW}  Se não for mais usá-las, encerre-as no Console EC2 (Instance state > Terminate instance).${NC}"
fi

# Script de User Data executado no boot da maquina
USER_DATA_SCRIPT='#!/bin/bash
export HOME=/root
export DEBIAN_FRONTEND=noninteractive

# Repete um comando que depende da rede, ate 5 vezes
tentar() {
  for i in 1 2 3 4 5; do "$@" && return 0; sleep 10; done
  return 1
}

# Atualizacao dos repositorios e instalacao do docker
tentar apt-get update -y
tentar apt-get install -y docker.io

# Inicializacao e habilitacao do servico docker
systemctl start docker
systemctl enable docker

# Adicionar usuario padrao do ubuntu ao grupo docker
usermod -aG docker ubuntu

# Criar pasta persistente do workspace com permissoes para UID/GID 1000 (usuario barbosa do container)
mkdir -p /home/ubuntu/workspace
chown -R 1000:1000 /home/ubuntu/workspace
chmod -R 775 /home/ubuntu/workspace

# Execucao do container (code-server em modo passwordless + Apache Spark).
tentar docker pull -q ghcr.io/labzinho/spark-lab-docker-image:'"${IMAGE_TAG}"'
docker run -d \
  --name spark-lab \
  --restart always \
  -p 8080:8080 \
  -v /home/ubuntu/workspace:/home/barbosa/project \
  ghcr.io/labzinho/spark-lab-docker-image:'"${IMAGE_TAG}"'
'

# Associa o LabInstanceProfile se a conta tiver um; o laboratorio funciona sem ele.
IAM_PROFILE_ARGS=()
if aws iam get-instance-profile --instance-profile-name "LabInstanceProfile" >/dev/null 2>&1; then
    IAM_PROFILE_ARGS=(--iam-instance-profile Name="LabInstanceProfile")
    echo -e "  -> IAM Instance Profile detectado: ${BOLD}LabInstanceProfile${NC}"
fi

# Lancamento da instancia: tenta cada tipo da lista, na ordem
INSTANCE_ID=""
SAIDA=""
for INSTANCE_TYPE in "${INSTANCE_TYPES[@]}"; do
    SUBNET_ID=$(subnet_para "${INSTANCE_TYPE}")
    if [ -z "${SUBNET_ID}" ]; then
        echo -e "${YELLOW}  [AVISO] Nenhuma subnet padrão numa zona que ofereça ${INSTANCE_TYPE}.${NC}"
        continue
    fi
    echo -e "  -> Provisionando ${BOLD}${INSTANCE_TAG_NAME}${NC} (${BOLD}${INSTANCE_TYPE}${NC}, ${SUBNET_ID})..."
    if SAIDA=$(aws ec2 run-instances \
        --region "${AWS_REGION}" \
        --image-id "${AMI_ID}" \
        --instance-type "${INSTANCE_TYPE}" \
        "${IAM_PROFILE_ARGS[@]}" \
        --subnet-id "${SUBNET_ID}" \
        --associate-public-ip-address \
        --security-group-ids "${SG_ID}" \
        --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${INSTANCE_TAG_NAME}}]" \
        --block-device-mappings '[{"DeviceName":"/dev/sda1","Ebs":{"VolumeSize":30,"VolumeType":"gp3","DeleteOnTermination":true}}]' \
        --user-data "${USER_DATA_SCRIPT}" \
        --query "Instances[0].InstanceId" \
        --output text 2>&1); then
        INSTANCE_ID=$(echo "${SAIDA}" | grep -oE 'i-[0-9a-f]+' | head -1)
        break
    fi
    # Só vale tentar outro tipo quando o problema é o tipo
    if echo "${SAIDA}" | grep -qiE 'free tier|InsufficientInstanceCapacity|\(Unsupported\)'; then
        echo -e "${YELLOW}  [AVISO] A conta ou a zona não aceitou ${INSTANCE_TYPE}; tentando outro tipo de mesmo porte.${NC}"
    else
        break
    fi
done

if [ -z "${INSTANCE_ID}" ]; then
    echo -e "${RED}[ERRO] A AWS não criou a instância. A resposta dela:${NC}"
    echo "${SAIDA:-Nenhuma subnet padrão disponível na VPC ${VPC_ID}.}" | sed 's/^/    /'
    echo -e "  Veja as causas mais comuns em 'O launch-lab.sh termina com erro', no Apêndice B do README."
    exit 1
fi
echo -e "  -> Instância criada com sucesso: ${BOLD}${INSTANCE_ID}${NC}"

# ------------------------------------------------------------------------------
# 5. Polling de Estado e Retorno Ergonômico ao Usuário
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[5/6] Aguardando a instância atingir o estado 'running'...${NC}"

while true; do
    CURRENT_STATE=$(aws ec2 describe-instances \
        --region "${AWS_REGION}" \
        --instance-ids "${INSTANCE_ID}" \
        --query "Reservations[0].Instances[0].State.Name" \
        --output text 2>/dev/null || echo "unknown")
    
    if [ "${CURRENT_STATE}" == "running" ]; then
        echo -e "  -> Estado atual: ${GREEN}${BOLD}running${NC}"
        break
    elif [ "${CURRENT_STATE}" == "terminated" ] || [ "${CURRENT_STATE}" == "shutting-down" ]; then
        echo -e "${RED}[ERRO] A instância foi encerrada inesperadamente (${CURRENT_STATE}).${NC}"
        exit 1
    fi
    echo -e "  -> Estado atual: ${YELLOW}${CURRENT_STATE}${NC} (aguardando 5 segundos...)"
    sleep 5
done

# Obter o Endereço IP Público da Instância
PUBLIC_IP=$(aws ec2 describe-instances \
    --region "${AWS_REGION}" \
    --instance-ids "${INSTANCE_ID}" \
    --query "Reservations[0].Instances[0].PublicIpAddress" \
    --output text)

if [ -z "${PUBLIC_IP}" ] || [ "${PUBLIC_IP}" == "None" ]; then
    echo -e "${YELLOW}[AVISO] O IP público ainda não está disponível. Consulte o console EC2.${NC}"
    PUBLIC_IP="<IP_PUBLICO_NO_CONSOLE_EC2>"
fi

# ------------------------------------------------------------------------------
# 6. Espera a IDE responder (Docker instalado, imagem baixada, container no ar)
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[6/6] Aguardando a IDE responder em http://${PUBLIC_IP}:8080 (de 3 a 5 minutos)...${NC}"
echo -e "  A instância está instalando o Docker e baixando a imagem do laboratório."
IDE_NO_AR=nao
for _ in $(seq 1 90); do
    if curl -s -o /dev/null --max-time 5 "http://${PUBLIC_IP}:8080/" 2>/dev/null; then
        IDE_NO_AR=sim
        break
    fi
    printf '.'
    sleep 5
done
echo

# Painel de Conclusao e Instrucoes de Acesso
echo -e "\n${GREEN}${BOLD}===================================================================${NC}"
if [ "${IDE_NO_AR}" == "sim" ]; then
    echo -e "${GREEN}${BOLD}            AMBIENTE DE LABORATÓRIO PRONTO PARA USO!              ${NC}"
else
    echo -e "${YELLOW}${BOLD}   INSTÂNCIA NO AR, MAS A IDE AINDA NÃO RESPONDEU                 ${NC}"
fi
echo -e "${GREEN}${BOLD}===================================================================${NC}"
echo -e " ${BOLD}Link de Acesso:${NC}   ${CYAN}${BOLD}http://${PUBLIC_IP}:8080${NC}  (sem senha)"
echo -e " ${BOLD}Spark UI:${NC}         http://${PUBLIC_IP}:8080/proxy/4040/jobs/ (com o pyspark aberto)"
echo -e " ${BOLD}History Server:${NC}   http://${PUBLIC_IP}:8080/proxy/18080/"
echo -e " ${BOLD}Instância:${NC}        ${INSTANCE_TAG_NAME}"
echo -e " ${BOLD}Instância ID:${NC}     ${INSTANCE_ID} (${INSTANCE_TYPE}, ${AWS_REGION})"
echo -e "-------------------------------------------------------------------"
if [ "${IDE_NO_AR}" != "sim" ]; then
    echo -e " Aguarde mais 2 minutos e abra o link. Se ele não abrir, veja o"
    echo -e " Apêndice B do README."
fi
echo -e " No primeiro boot, o container gera os dados do laboratório: cerca de"
echo -e " 1 minuto. Confira no terminal da IDE com:"
echo -e "   cat /var/log/lab/carga.log"
echo -e " ${BOLD}A instância tem custo enquanto estiver ligada e não desliga sozinha:${NC}"
echo -e " ao terminar, pare-a no Console EC2 (Instance state > Stop instance)."
echo -e "${GREEN}${BOLD}===================================================================${NC}\n"
