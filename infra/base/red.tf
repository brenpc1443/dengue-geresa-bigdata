# Red propia y mínima para EMR (no se toca la VPC por defecto de la cuenta).
# Subred PÚBLICA con IP pública: evita el NAT Gateway (US$ 0.045 por hora y por GB).
# Ningún puerto queda abierto a internet: EMR crea sus grupos de seguridad administrados sin reglas de entrada públicas.
# El punto de enlace de S3 (gratis) hace que el tráfico a S3 no salga a internet.

resource "aws_vpc" "emr" {
  # checkov:skip=CKV2_AWS_11: los registros de flujo de la VPC cuestan (CloudWatch o S3) y el proyecto dura 2 semanas con ~US$ 9 de presupuesto.
  cidr_block           = "10.20.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags = {
    Name = "${var.proyecto}-vpc"
    # EMR crea sus grupos de seguridad administrados solo si la VPC lleva esta etiqueta
    "for-use-with-amazon-emr-managed-policies" = "true"
  }
}

resource "aws_internet_gateway" "emr" {
  vpc_id = aws_vpc.emr.id
  tags   = { Name = "${var.proyecto}-igw" }
}

# Seguridad: el grupo por defecto de la VPC no admite ningún tráfico (EMR crea y usa sus propios grupos administrados).
resource "aws_default_security_group" "emr" {
  vpc_id = aws_vpc.emr.id
  tags   = { Name = "${var.proyecto}-sg-por-defecto-cerrado" }
}

resource "aws_subnet" "publica" {
  # checkov:skip=CKV_AWS_130: subred pública a propósito; la alternativa (subred privada) exige un NAT Gateway de US$ 0.045/h (~US$ 33 al mes).
  vpc_id                  = aws_vpc.emr.id
  cidr_block              = "10.20.1.0/24"
  availability_zone       = var.zona
  map_public_ip_on_launch = true
  tags = {
    Name = "${var.proyecto}-subred-publica"
    # La política administrada AmazonEMRServicePolicy_v2 solo actúa sobre subredes con esta etiqueta
    "for-use-with-amazon-emr-managed-policies" = "true"
  }
}

resource "aws_route_table" "publica" {
  vpc_id = aws_vpc.emr.id
  tags   = { Name = "${var.proyecto}-rutas-publicas" }
}

resource "aws_route" "internet" {
  route_table_id         = aws_route_table.publica.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.emr.id
}

resource "aws_route_table_association" "publica" {
  subnet_id      = aws_subnet.publica.id
  route_table_id = aws_route_table.publica.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.emr.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.publica.id]
  tags              = { Name = "${var.proyecto}-s3" }
}
