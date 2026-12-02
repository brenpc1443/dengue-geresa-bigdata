variable "region" {
  type    = string
  default = "us-east-1"
}

variable "proyecto" {
  type    = string
  default = "dengue-geresa"
}

variable "vence" {
  description = "Fecha (AAAA-MM-DD) en que se destruye todo; va como etiqueta."
  type        = string
  validation {
    condition     = can(regex("^\\d{4}-\\d{2}-\\d{2}$", var.vence))
    error_message = "Use el formato AAAA-MM-DD."
  }
}

variable "corrida" {
  description = "Identificador de la corrida (forma parte del nombre del clúster)."
  type        = string
  default     = "corrida"
}

# ---- salidas de la capa base
variable "bucket" {
  description = "Bucket del data lake (salida `bucket` de infra/base)."
  type        = string
}

variable "subnet_id" {
  description = "Subred pública (salida `subnet_id` de infra/base)."
  type        = string
}

variable "rol_servicio_arn" {
  type = string
}

variable "perfil_instancias_arn" {
  type = string
}

# ---- tamaño del clúster
variable "release" {
  description = "Versión de EMR: trae Spark 3.5.8 y Hadoop 3.4.2 (tabla oficial de versiones, 2026-12-01)."
  type        = string
  default     = "emr-7.14.0"
}

variable "tipo_instancia" {
  description = "4 vCPU y 16 GiB; US$ 0.192/h On-Demand + US$ 0.048/h de recargo EMR (Price List, 2026-12-01)."
  type        = string
  default     = "m5.xlarge"
}

variable "n_core" {
  description = "Nodos core: 1 en la prueba de humo, 2 en las corridas, 4 en la prueba x100."
  type        = number
  default     = 2
  validation {
    condition     = var.n_core >= 1 && var.n_core <= 4
    error_message = "n_core debe estar entre 1 y 4 (el presupuesto del proyecto no cubre más)."
  }
}

variable "usar_spot" {
  description = "true: nodos core Spot (≈ 68 % menos según el Spot Advisor, referencial). false: On-Demand."
  type        = bool
  default     = true
}

variable "precio_maximo_spot" {
  description = "Tope por hora de los nodos Spot: el precio On-Demand de m5.xlarge."
  type        = string
  default     = "0.192"
}

variable "idle_timeout_s" {
  description = "Segundos sin pasos tras los cuales el clúster se apaga solo (EMR admite de 60 a 604800)."
  type        = number
  default     = 1800
  validation {
    condition     = var.idle_timeout_s >= 60 && var.idle_timeout_s <= 3600
    error_message = "Entre 60 y 3600 segundos: más de una hora ocioso es un gasto que no se justifica."
  }
}

variable "ebs_gb" {
  type    = number
  default = 64
}

variable "python_bin" {
  description = "Intérprete de PySpark. pypdf 7 exige Python >= 3.10; el de EMR por defecto es 3.9."
  type        = string
  default     = "/usr/bin/python3.11"
}
